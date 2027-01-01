use capsid_error::{Error, Result};
use capsid_model::change::Delay;
use clap::{ArgAction, Args, Parser};
use http::Uri;
use url::form_urlencoded;

use crate::{
    browser::start::{self, Secret},
    cli::parse,
    egress::EgressArgs,
};

// What whoever connects an agent decides about the sandboxes that its tools
// start. The model can name another image, and no tool takes anything else of
// these from it: a page or a file that it reads could talk it into them.
#[derive(Clone, Args)]
pub(crate) struct Settings {
    #[command(flatten)]
    pub(crate) egress: EgressArgs,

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

    #[arg(
        long,
        value_name = "TIME",
        value_parser = parse::delay,
        help = "Let each sandbox sleep after this long without use, until its next call, or `never`; 10m by default"
    )]
    pub(crate) sleep_after: Option<Delay>,

    #[arg(
        long,
        value_name = "NAME",
        help = "The image of a sandbox that is started without one"
    )]
    pub(crate) image: Option<String>,

    #[arg(
        long,
        value_name = "PREFIX",
        default_value = "agent-",
        help = "What the names of the images that the tools make start with, so that they replace no others; an empty one allows every name"
    )]
    pub(crate) image_prefix: String,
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
}
