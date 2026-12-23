use capsid_core::testing::Result;

use super::*;

const ANYCAST: &str = r#"
        address = "203.0.113.10"
        edges = { site = "ams" }

        [bgp]
        asn = 65512
        peers = [{ address = "gateway", asn = 65512 }]
    "#;

const FLOATING: &str = r#"
        address = "192.168.1.50"

        [floating]
        router_id = 51
    "#;

fn check(text: &str) -> Result<AddressSpec> {
    let spec: AddressSpec = toml::from_str(text)?;
    spec.validate()?;
    Ok(spec)
}

#[test]
fn test_a_spec_shares_an_address_one_way() -> Result {
    let spec = check(ANYCAST)?;
    let Sharing::Bgp(bgp) = &spec.sharing else {
        return Err("not shared by BGP".into());
    };
    assert_eq!(bgp.hold_seconds, 9);
    assert_eq!(bgp.prefix(spec.address).to_string(), "203.0.113.10/32");
    assert_eq!(
        check(FLOATING)?.sharing,
        Sharing::Floating(Floating {
            router_id: 51,
            interval_ms: 1_000,
        })
    );

    let both = format!("{FLOATING}\n[bgp]\nasn = 1\npeers = []");
    assert!(check(&both).is_err_and(|error| error.to_string().contains("either")));
    assert!(check("address = \"203.0.113.10\"").is_err());
    assert_eq!(
        serde_json::from_str::<AddressSpec>(&serde_json::to_string(&spec)?)?,
        spec
    );
    Ok(())
}

#[test]
fn test_a_spec_that_cannot_work_is_refused() {
    let wrong = [
        (ANYCAST, "203.0.113.10", "127.0.0.1", "unicast"),
        (ANYCAST, "203.0.113.10", "169.254.0.9", "unicast"),
        (ANYCAST, "203.0.113.10", "2001:db8::1", "same family"),
        (ANYCAST, "gateway", "router", "IP address or `gateway`"),
        (
            ANYCAST,
            "asn = 65512 }",
            "asn = 65512, multihop = 2 }",
            "`multihop`",
        ),
        (
            ANYCAST,
            "asn = 65512\n",
            "asn = 65512\nhold_seconds = 2\n",
            "hold_seconds",
        ),
        (
            ANYCAST,
            "asn = 65512\n",
            "asn = 65512\nannounce = \"198.51.100.0/24\"\n",
            "doesn't contain",
        ),
        (
            ANYCAST,
            "asn = 65512\n",
            "asn = 65512\nannounce = \"203.0.113.10/24\"\n",
            "isn't a prefix",
        ),
        (
            ANYCAST,
            "asn = 65512\n",
            "asn = 65512\ncommunities = [\"64512:70000\"]\n",
            "community",
        ),
        (FLOATING, "router_id = 51", "router_id = 0", "router_id"),
        (
            FLOATING,
            "router_id = 51",
            "router_id = 51\ninterval_ms = 105",
            "multiple of 10",
        ),
    ];
    for (spec, old, new, expected) in wrong {
        let error = check(&spec.replace(old, new))
            .err()
            .map_or_else(String::new, |error| error.to_string());
        assert!(error.contains(expected), "{new}: {error}");
    }
}

#[test]
fn test_communities_keep_their_form() -> Result {
    assert_eq!(
        "64515:6000".parse::<Community>()?,
        Community::Standard(64_515, 6_000)
    );
    let large: Community = "4200000000:1:2".parse()?;
    assert_eq!(large, Community::Large(4_200_000_000, 1, 2));
    assert_eq!(large.to_string(), "4200000000:1:2");
    assert!("1".parse::<Community>().is_err());
    Ok(())
}

#[test]
fn test_a_password_can_stand_in_a_configuration_file() {
    for password in ["", "a b", "a\"b", "a\\b", "a\nb", "é"] {
        assert!(BgpPassword::create(password).is_err(), "{password:?}");
    }
    let password = BgpPassword::create("hunter2#;{}");
    assert_eq!(
        password
            .as_ref()
            .map(|password| format!("{password:?}"))
            .ok(),
        Some("BgpPassword(..)".to_owned())
    );
}
