// SPDX-License-Identifier: AGPL-3.0-only
use crate::server::FetchedServer;
use crate::server::stop::ServerStopError;
use crate::utils::{ChannelAdapter, ChannelError, ChannelWriteData};
use crate::{ServerContainerWrite, ServerData};
use bollard::Docker;
use core::sync::atomic::AtomicU16;
use core::time::Duration;
use ringbuffer::RingBuffer as _;
use std::sync::Arc;
use tokio::io::AsyncWriteExt as _;
use tokio::sync::Mutex;
use tokio::sync::broadcast::Sender;
use tokio::sync::broadcast::error::RecvError;
use tokio::time::Instant;
use tracing::{debug, error, warn};

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum TerminalSessionOrigin {
    Ssh,
    Web,
}

pub struct TerminalSession {
    pub time: Instant,
    pub origin: TerminalSessionOrigin,
    pub cols: Arc<AtomicU16>,
    pub rows: Arc<AtomicU16>,
}

pub type CommandRecorder = Box<dyn Fn(String) + Send + Sync>;

pub struct TerminalData {
    pub sender: Arc<Sender<ChannelWriteData>>,
    pub attach_write: Arc<Mutex<Option<ServerContainerWrite>>>,
    pub cols: Arc<AtomicU16>,
    pub rows: Arc<AtomicU16>,
    pub origin: TerminalSessionOrigin,
    pub write: bool,
    /// Called with every command line the session submits
    pub on_command: Option<CommandRecorder>,
}

const COMMAND_MAX_LENGTH: usize = 1024;

#[derive(Default)]
enum Escape {
    #[default]
    None,
    Start,
    Sequence,
}

/// Reassembles the command lines typed into a terminal from its raw input.
#[derive(Default)]
pub struct CommandLine {
    line: Vec<u8>,
    escape: Escape,
}

impl CommandLine {
    pub fn feed(&mut self, input: &[u8]) -> Vec<String> {
        let mut commands = Vec::new();
        for &byte in input {
            match self.escape {
                Escape::Start => {
                    self.escape = if byte == b'[' || byte == b'O' {
                        Escape::Sequence
                    } else {
                        Escape::None
                    };
                    continue;
                }
                Escape::Sequence => {
                    if (0x40..=0x7e).contains(&byte) {
                        self.escape = Escape::None;
                    }
                    continue;
                }
                Escape::None => {}
            }
            match byte {
                b'\r' | b'\n' => {
                    let command = String::from_utf8_lossy(&self.line).trim().to_owned();
                    self.line.clear();
                    if !command.is_empty() {
                        commands.push(command);
                    }
                }
                0x7f | 0x08 => {
                    self.line.pop();
                }
                0x03 | 0x15 => self.line.clear(),
                0x1b => self.escape = Escape::Start,
                0x00..=0x1f => {}
                _ => {
                    if self.line.len() < COMMAND_MAX_LENGTH {
                        self.line.push(byte);
                    }
                }
            }
        }
        commands
    }
}

pub async fn new_session<
    A: ChannelAdapter<E, J, Q> + Send + 'static,
    E: Send + 'static,
    J: Send + 'static,
    Q: Send + 'static,
>(
    id: u32,
    mut state: A,
    TerminalData {
        sender,
        attach_write,
        rows,
        origin,
        cols,
        write,
        on_command,
    }: TerminalData,
    docker: Arc<Docker>,
    server_data: Arc<ServerData>,
) {
    let buffer = Arc::clone(&server_data.buffer);
    let (sessions_arc, session_id) = {
        let sessions_arc = Arc::clone(&server_data.sessions);
        let mut sessions = sessions_arc.lock().await;
        let session_id = uuid::Uuid::new_v4();
        sessions.insert(
            session_id,
            TerminalSession {
                time: Instant::now(),
                origin,
                cols: Arc::clone(&cols),
                rows: Arc::clone(&rows),
            },
        );
        drop(sessions);
        update_size(id, &docker, &server_data).await;
        (sessions_arc, session_id)
    };

    let buffer = buffer.lock().await;
    let mut recv = sender.subscribe();
    let history = buffer.to_vec();
    // A slow client must not block the console while the history is written
    drop(buffer);
    state.write(ChannelWriteData::Terminal(history)).await;

    let mut last_sent = Instant::now();
    let mut ping_sent = false;
    let mut command_line = CommandLine::default();

    loop {
        if Instant::now().duration_since(last_sent) > Duration::from_secs(10) && A::send_ping() {
            if ping_sent {
                debug!("Closing connection. Terminal session timed out");
                state.close().await;
                {
                    let mut sessions = sessions_arc.lock().await;
                    sessions.remove(&session_id);
                    drop(sessions);
                    update_size(id, &docker, &server_data).await;
                };
                return;
            }
            let _ = state.write(ChannelWriteData::Ping).await;
            ping_sent = true;
            last_sent = Instant::now();
        }
        {
            tokio::select! {
                _timeout = tokio::time::sleep(Duration::from_secs(10)) => {}
                stdout = recv.recv() => {
                    match stdout {
                        Ok(data) => {
                            let result = state.write(data).await;
                            if let Err(err) = state.write_transform(result) {
                                if let ChannelError::IO(ref err) = err {
                                    warn!("Channel disconnected with error: {err:?}");
                                }
                                drop(err);
                                state.close().await;
                                {
                                    let mut sessions = sessions_arc.lock().await;
                                    sessions.remove(&session_id);
                                    drop(sessions);
                                    update_size(id, &docker, &server_data).await;
                                };
                                return;
                            }
                            state.flush().await;
                        }
                        Err(RecvError::Lagged(_)) => {},
                        Err(RecvError::Closed) => {
                            error!("Closing connection. Internal Sender disconnected");
                            {
                                let mut sessions = sessions_arc.lock().await;
                                sessions.remove(&session_id);
                                drop(sessions);
                                update_size(id, &docker, &server_data).await;
                            };
                            state.close().await;
                            return;
                        }
                    }
                }
                message = state.read() => {
                    let message = state.read_transform(message);
                    match message {
                        Ok(message) => {
                            last_sent = Instant::now();
                            ping_sent = false;
                            if write {
                                if let Some(on_command) = &on_command {
                                    for command in command_line.feed(&message) {
                                        on_command(command);
                                    }
                                }
                                match *attach_write.lock().await {
                                    None => {}
                                    Some(ref mut write) => {
                                        let _ = write.write_all(&message).await;
                                        let _ = write.flush().await;
                                    }
                                }
                            }
                        },
                        Err(err) => {
                            if let ChannelError::IO(ref io) = err {
                                warn!("Channel disconnected with error: {:?}", io);
                            }
                            drop(err);
                            state.close().await;
                            {
                                let mut sessions = sessions_arc.lock().await;
                                sessions.remove(&session_id);
                                drop(sessions);
                                update_size(id, &docker, &server_data).await;
                            };
                            return;
                        }
                    }
                }
            };
        };
    }
}

pub async fn update_size(id: u32, docker: &Docker, server_data: &ServerData) {
    let sessions = server_data.sessions.lock().await;
    let mut sessions_vec: Vec<_> = sessions.iter().collect();
    sessions_vec.sort_by_key(|(_id, TerminalSession { time, .. })| *time);
    sessions_vec.sort_by_key(|(_id, TerminalSession { origin, .. })| match origin {
        TerminalSessionOrigin::Ssh => 0u8,
        TerminalSessionOrigin::Web => 1u8,
    });
    for (_id, TerminalSession { cols, rows, .. }) in sessions_vec {
        use core::sync::atomic::Ordering;
        let cols = cols.load(Ordering::Relaxed);
        let rows = rows.load(Ordering::Relaxed);
        if cols == 0 || rows == 0 {
            continue;
        }

        drop(sessions);
        if (server_data.size.0.load(Ordering::Relaxed) != cols
            || server_data.size.1.load(Ordering::Relaxed) != rows)
            && let Err(err) =
                FetchedServer::update_tty_size(id, docker, server_data, cols, rows).await
        {
            if matches!(err, ServerStopError::NotRunning) {
                return;
            }
            warn!("Failed to resize tty to {cols},{rows}: {err:?}");
        }
        break;
    }
}

#[cfg(test)]
mod tests {
    use super::{CommandLine, TerminalData, TerminalSessionOrigin, new_session};
    use crate::ServerData;
    use crate::utils::{ChannelAdapter, ChannelError, ChannelWriteData};
    use async_trait::async_trait;
    use bollard::{API_DEFAULT_VERSION, Docker};
    use core::future::pending;
    use core::sync::atomic::AtomicU16;
    use core::time::Duration;
    use std::sync::Arc;
    use tokio::sync::Notify;

    /// A client that stopped reading, so every write hangs.
    struct StalledClient(Arc<Notify>);

    #[async_trait]
    impl ChannelAdapter<(), (), ()> for StalledClient {
        async fn read(&mut self) {
            pending::<()>().await;
        }

        fn read_transform(&mut self, _data: ()) -> Result<Vec<u8>, ChannelError> {
            Ok(Vec::new())
        }

        async fn write(&mut self, _data: ChannelWriteData) {
            self.0.notify_one();
            pending::<()>().await;
        }

        fn write_transform(&mut self, _data: ()) -> Result<(), ChannelError> {
            Ok(())
        }

        async fn flush(&mut self) {}

        async fn close(self) {}

        fn send_ping() -> bool {
            false
        }
    }

    #[tokio::test]
    async fn stalled_client_does_not_block_the_console() {
        let server_data = Arc::new(ServerData::default());
        let docker = Docker::connect_with_http("http://localhost:1", 1, API_DEFAULT_VERSION)
            .expect("docker client");
        let writing = Arc::new(Notify::new());

        let session = tokio::task::spawn(new_session(
            1,
            StalledClient(Arc::clone(&writing)),
            TerminalData {
                sender: Arc::clone(&server_data.sender),
                attach_write: Arc::clone(&server_data.attach_write),
                cols: Arc::new(AtomicU16::new(0)),
                rows: Arc::new(AtomicU16::new(0)),
                origin: TerminalSessionOrigin::Web,
                write: false,
                on_command: None,
            },
            Arc::new(docker),
            Arc::clone(&server_data),
        ));

        writing.notified().await;
        let buffer = tokio::time::timeout(Duration::from_secs(1), server_data.buffer.lock()).await;
        assert!(buffer.is_ok(), "stalled client holds the terminal buffer");
        drop(buffer);
        session.abort();
    }

    #[test]
    fn command_line_reassembles_typed_commands() {
        let mut line = CommandLine::default();
        assert_eq!(line.feed(b"say hel"), Vec::<String>::new());
        assert_eq!(line.feed(b"lo\r"), vec!["say hello".to_owned()]);
        assert_eq!(line.feed(b"stopx\x7f\x1b[A\n"), vec!["stop".to_owned()]);
        assert_eq!(line.feed(b"op\x03\r  \r"), Vec::<String>::new());
    }
}
