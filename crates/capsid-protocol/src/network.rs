macro_rules! host {
    ($suffix:literal) => {
        concat!("172.30.0.1", $suffix)
    };
}

pub const HOST_ADDRESS: &str = host!("");

pub const HOST_CIDR: &str = host!("/30");

pub const GUEST_ADDRESS: &str = "172.30.0.2";

pub const GUEST_CIDR: &str = "172.30.0.2/30";

pub const PRIVATE_SERVICES: &str = "198.19.0.0/16";

pub const PRIVATE_SERVICES_PREFIX: [u8; 2] = [198, 19];

// The addresses that stand for the names a sandbox reaches through its gateway.
pub const NAMES: &str = "198.18.0.0/16";

pub const NAMES_PREFIX: [u8; 2] = [198, 18];

pub const HOST_MAC: &str = "02:fc:00:00:00:01";

pub const GUEST_MAC: &str = "02:fc:00:00:00:02";

pub const DNS_ADDRESS: &str = host!(":53");

pub const PRIVATE_GATEWAY_ADDRESS: &str = host!(":1054");

pub const EGRESS_GATEWAY_ADDRESS: &str = host!(":1055");

pub const RESOLV_CONF: &str = concat!("nameserver ", host!(""), "\noptions timeout:2 attempts:2\n");
