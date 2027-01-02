// SPDX-License-Identifier: AGPL-3.0-only
use core::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use core::time::Duration;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::{Attempt, Policy};
use reqwest::{Client, Url};
use std::io;
use std::io::ErrorKind;
use url::Host;

const MAX_REDIRECTS: usize = 10;

struct PublicResolver;

impl Resolve for PublicResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|addr| match addr {
                    SocketAddr::V4(addr) => is_public_ipv4(*addr.ip()),
                    SocketAddr::V6(addr) => is_public_ipv6(*addr.ip()),
                })
                .collect();
            if addrs.is_empty() {
                return Err(io::Error::new(
                    ErrorKind::PermissionDenied,
                    format!("{host} does not resolve to a public address"),
                )
                .into());
            }
            let addrs: Addrs = Box::new(addrs.into_iter());
            Ok(addrs)
        })
    }
}

pub(crate) fn download_client() -> Result<Client, reqwest::Error> {
    Client::builder()
        .dns_resolver(PublicResolver)
        .redirect(Policy::custom(redirect))
        .no_proxy()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(60))
        .timeout(Duration::from_hours(1))
        .build()
}

fn redirect(attempt: Attempt<'_>) -> reqwest::redirect::Action {
    if attempt.previous().len() >= MAX_REDIRECTS {
        attempt.error("too many redirects")
    } else if is_public_url(attempt.url()) {
        attempt.follow()
    } else {
        attempt.error("redirect to a non-public address")
    }
}

pub(crate) fn is_public_url(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
        && match url.host() {
            Some(Host::Domain(_)) => true,
            Some(Host::Ipv4(ip)) => is_public_ipv4(ip),
            Some(Host::Ipv6(ip)) => is_public_ipv6(ip),
            None => false,
        }
}

const fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [first, second, third, _] = ip.octets();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_multicast()
        || first == 0
        || first >= 240
        || (first == 100 && (second & 0xc0) == 64)
        || (first == 192 && second == 0 && third == 0)
        || (first == 198 && (second & 0xfe) == 18))
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(ipv4) = ip.to_ipv4_mapped() {
        return is_public_ipv4(ipv4);
    }
    let [first, second, third, fourth, fifth, sixth, ..] = ip.segments();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_multicast()
        || ip.is_unique_local()
        || ip.is_unicast_link_local()
        || [first, second, third, fourth, fifth, sixth] == [0; 6]
        || (first & 0xffc0) == 0xfec0
        || (first == 0x2001 && second == 0x0db8)
        || (first == 0x0064 && second == 0xff9b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_internal_urls() {
        for url in [
            "http://127.0.0.1/",
            "http://0x7f.1/",
            "http://0.0.0.0/",
            "http://0/",
            "http://0.1.2.3/",
            "http://[::]/",
            "http://[::ffff:0.0.0.0]/",
            "http://10.0.0.1/",
            "http://169.254.169.254/latest/meta-data",
            "http://100.64.0.1/",
            "http://[::1]/",
            "http://[::ffff:127.0.0.1]/",
            "http://[fd00::1]/",
            "http://[fe80::1]/",
            "file:///etc/passwd",
        ] {
            assert!(
                !is_public_url(&Url::parse(url).expect("valid url")),
                "{url}"
            );
        }
    }

    #[test]
    fn accepts_public_urls() {
        for url in [
            "https://example.com/file.jar",
            "http://1.1.1.1/",
            "http://[2606:4700:4700::1111]/",
        ] {
            assert!(is_public_url(&Url::parse(url).expect("valid url")), "{url}");
        }
    }
}
