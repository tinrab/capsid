use capsid_error::{Error, Result};
use capsid_model::EgressPolicy;
use clap::{ArgAction, Args, Parser};
use http::Uri;
use url::form_urlencoded;

use crate::browser::start::{self, Secret};

// What whoever connects an agent decides about the sandboxes that its tools
// start. No tool takes these from the model: a page or a file that it reads
// could talk it into them.
#[derive(Clone, Default, Args)]
pub(crate) struct Settings {
    #[arg(
        long,
        help = "Where the sandboxes that the tools start may connect; `none` by default"
    )]
    pub(crate) egress: Option<EgressPolicy>,

    #[arg(
        long,
        conflicts_with = "egress",
        help = "The egress policy of the sandboxes that the tools start, by name or ID:REVISION"
    )]
    pub(crate) egress_policy: Option<String>,

    #[arg(
        long = "secret",
        value_name = "NAME=SECRET@HOST",
        value_parser = start::secret,
        help = "A secret of the project that `browser_fill` types as NAME, only into pages of HOST; repeat for several"
    )]
    pub(crate) secrets: Vec<(String, Secret)>,

    // With a value too, for the query of the server's URL.
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = false,
        value_name = "BOOL",
        action = ArgAction::Set,
        help = "Record the screens of the browsers that the tools start into /var/lib/recordings"
    )]
    pub(crate) record: bool,
}

#[derive(Parser)]
#[command(no_binary_name = true, disable_help_flag = true)]
struct Line {
    #[command(flatten)]
    settings: Settings,
}

impl Settings {
    // Reads the options of `capsid mcp` from the query of the server's URL.
    pub(crate) fn from_url(url: &Uri) -> Result<Self> {
        let query = url.query().unwrap_or_default();
        let options = form_urlencoded::parse(query.as_bytes())
            .map(|(option, value)| format!("--{option}={value}"));
        let line = Line::try_parse_from(options).map_err(|error| {
            Error::invalid("the server's URL has settings that `capsid mcp` doesn't take")
                .with_source(error)
        })?;
        Ok(line.settings)
    }

    pub(crate) fn has_network(&self) -> bool {
        self.egress_policy.is_some() || !matches!(self.egress, None | Some(EgressPolicy::None))
    }
}
