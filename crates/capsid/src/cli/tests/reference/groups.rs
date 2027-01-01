// The pages of the command reference, in the order of the sidebar. Every
// command at the top level belongs to one of them.
pub(crate) struct Group {
    pub(crate) file: &'static str,

    pub(crate) title: &'static str,

    pub(crate) description: &'static str,

    pub(crate) intro: &'static str,

    pub(crate) commands: &'static [&'static str],
}

pub(crate) const GROUPS: &[Group] = &[
    Group {
        file: "sandboxes",
        title: "Sandboxes",
        description: "Commands that start, watch, stop, move, sleep, checkpoint, and restore sandboxes.",
        intro: "Use these commands to run an image in a [sandbox](/docs/concepts/instances), work in it, and keep or move what it holds.",
        commands: &[
            "run",
            "ps",
            "inspect",
            "attempts",
            "logs",
            "result",
            "exec",
            "forward",
            "screen",
            "link",
            "start",
            "set",
            "stop",
            "sleep",
            "cancel",
            "rm",
            "move",
            "moves",
            "checkpoint",
            "restore",
            "fork",
            "pending",
        ],
    },
    Group {
        file: "files",
        title: "Files",
        description: "Commands that copy files into and out of sandboxes, and bundles of code that sandboxes mount.",
        intro: "Use these commands to move files between your machine and a sandbox, and to import the code that sandboxes mount.\n[Storage](/docs/reference/cli/storage) has the volumes, datasets, and buckets that outlive a sandbox.",
        commands: &["cp", "fs", "bundle"],
    },
    Group {
        file: "browsers",
        title: "Browsers",
        description: "Commands that build the browser's image, start browsers in sandboxes, and drive them.",
        intro: "Use these commands to run Chromium in a sandbox for an agent.\n[Browser](/docs/reference/browser) has the rules for its code, profiles, and secrets.",
        commands: &["browser"],
    },
    Group {
        file: "blender",
        title: "Blender",
        description: "The commands that run Blender in sandboxes.",
        intro: "Use these commands to build models and render with Blender, on many files at once or step by step in a Blender that stays open.\n[Blender](/docs/reference/blender) has the rules for its files, its image, and GPUs.",
        commands: &["blender"],
    },
    Group {
        file: "images",
        title: "Images",
        description: "Commands that pull, build, commit, import, and remove images, and logins at registries.",
        intro: "Use these commands to get the images that sandboxes start from, and to make your own.",
        commands: &["image", "pull", "build", "commit", "registry"],
    },
    Group {
        file: "storage",
        title: "Storage",
        description: "Commands for volumes, datasets, buckets, and shared workspaces.",
        intro: "Use these commands to manage data that outlives a sandbox, or that several sandboxes share.",
        commands: &["volume", "dataset", "bucket", "workspace"],
    },
    Group {
        file: "services",
        title: "Services and jobs",
        description: "Commands that deploy and scale workloads, run groups of jobs, keep pools, and inject faults.",
        intro: "Use these commands to deploy a [manifest](/docs/reference/manifest) as a service or a job, and to change what runs.",
        commands: &["deploy", "workload", "scale", "job-group", "pool", "fault"],
    },
    Group {
        file: "functions",
        title: "Functions",
        description: "Commands that deploy functions, call them, and read their calls.",
        intro: "Use these commands to deploy a [function](/docs/reference/function) and to call it.",
        commands: &["function"],
    },
    Group {
        file: "durables-and-ledgers",
        title: "Durables and ledgers",
        description: "Commands for durable classes, their objects, and replicated logs.",
        intro: "Use these commands to keep state by key in durables, and ordered entries in ledgers.",
        commands: &["durable", "ledger"],
    },
    Group {
        file: "scripts-and-routes",
        title: "Scripts and routes",
        description: "Commands for scripts, routes and their API keys and certificates, hooks, kinds, and objects.",
        intro: "Use these commands to run JavaScript in your project, and to route host names to services, functions, and scripts.",
        commands: &[
            "script",
            "route",
            "open",
            "key",
            "certificate",
            "hook",
            "kind",
            "object",
        ],
    },
    Group {
        file: "network-and-secrets",
        title: "Network and secrets",
        description: "Commands for private networks, egress, secrets, KMS keys, certificate authorities, and identity.",
        intro: "Use these commands to decide what a sandbox can reach, and to give it secrets, keys, and an identity.",
        commands: &[
            "network", "egress", "secret", "kms", "ca", "issuer", "identity",
        ],
    },
    Group {
        file: "projects-and-access",
        title: "Projects and access",
        description: "Commands for projects, profiles, usage, sign-in, tokens, and roles.",
        intro: "Use these commands to divide a cluster into projects, to limit and watch what they use, and to say who may do what.",
        commands: &[
            "project", "profile", "usage", "price", "limits", "activity", "events", "log-sink",
            "login", "logout", "whoami", "session", "token", "access", "role", "oidc",
        ],
    },
    Group {
        file: "development",
        title: "Development",
        description: "Commands that run a repository's code from capsid.toml, and serve Capsid to SDKs and agents.",
        intro: "Use these commands to run a repository from its [`capsid.toml`](/docs/reference/dev-file), and to connect SDKs and agents.",
        commands: &["dev", "api", "mcp"],
    },
    Group {
        file: "testing",
        title: "Testing",
        description: "The commands that test a database, and that run a simulated cluster for the tests of programs.",
        intro: "`capsid check` tests whether a database keeps its promises.\n`capsid sim` runs programs that use the [guest API](/docs/reference/guest-api) without sandboxes, and [Simulator](/docs/reference/simulator) says what it has and what it leaves out.",
        commands: &["check", "sim"],
    },
    Group {
        file: "clusters",
        title: "Clusters",
        description: "Commands for contexts, clusters and their nodes, proxies, the keyring, and recovery.",
        intro: "Use these commands to reach a cluster from your machine, and to set up and look after its hosts.",
        commands: &[
            "context", "ssh", "cluster", "node", "proxy", "keyring", "peer", "recovery", "top",
        ],
    },
    Group {
        file: "host",
        title: "The host",
        description: "Commands that install, check, start, and remove Capsid on a host, and run its daemon.",
        intro: "Use these commands on a host itself.\n`capsid install` sets up a service that runs `capsid daemon` or `capsid worker` for you.",
        commands: &[
            "install",
            "uninstall",
            "up",
            "doctor",
            "daemon",
            "worker",
            "version",
        ],
    },
];

pub(crate) const INDEX: &str = "\
---
title: Commands
description: Every capsid command with a link to its options, and the options that mean the same on all of them.
---

Find a command here, and follow its link for its arguments and options.
`capsid COMMAND --help` prints the same text.

In the tables, **Default** is what applies without the option; where it's empty, the meaning says it.
A default such as `$CAPSID_PROJECT` is the value of that environment variable, if it's set.
A duration is a whole number with a unit, `ms`, `s`, `m`, `h`, or `d`, such as `500ms` or `30s`.
";

pub(crate) const COMMON_OPTIONS: &str = "
`--context` and `--socket` choose the daemon that a command talks to.
A command that works on the host itself, such as `capsid doctor` or `capsid install`, refuses both.

## Options that mean the same everywhere

Not every command has these options, but they mean the same on each that does.

| Option               | Meaning                                                             |
| -------------------- | ------------------------------------------------------------------- |
| `-d`, `--detach`     | Returns at once; without it, the command waits for what it starts   |
| `--timeout DURATION` | How long to wait; what the command started keeps running after that |
| `--yes`              | Confirms that a command may remove data that can't be brought back  |
| `--request-id ID`    | Sends a change again without doing it twice                         |

**Rules**

- A command that needs `--yes` fails with `invalid_input` without it, and changes nothing.
- `--timeout` of `capsid exec` ends the command, and that of `capsid hook put` is how long the hook may take to answer.
- Commands that print a request ID accept it again in `--request-id`: see [Request IDs](/docs/reference#request-ids).
";
