# Writing the documentation

These rules are for the pages of the documentation site in `www/docs/content/docs`.
The README, `AGENTS.md`, help texts of the CLI, and error messages follow the parts on sentences and names.

In order of importance, a page is right, it answers one question, and it is easy to read.
"Use", "keep", and "don't" are requirements; "prefer" is the default, and you may depart from it for a reason.

## Facts

The code decides what is true, not the page, an older page, or memory.

- Check every claim that can be checked before you write it: names, defaults, ranges, units, statuses, messages, timings, order, and who may do what.
- Read the code that enforces a limit, not only the constant.
  A constant can be compared with `<` or `<=`, applied to another unit, or not used at all.
- Write the rules between fields.
  "Not with a `[volumes]` table" matters more to a reader than the field's meaning, and the code refuses the file without it.
- Say what doesn't work and what isn't covered.
  A promise such as "nothing is lost" needs its exceptions in the same place, and in pages about security and failures a missing exception is a mistake.
- Copy output from a run.
  If you can't run it, build it from the code that prints it, field by field.
- Each fact has one page that explains it in full.
  Other pages say the part they need in a sentence and link to it.
  A guide says everything that its reader needs, also if another guide says it too.

| Fact                                            | Its page                                      |
| ----------------------------------------------- | --------------------------------------------- |
| What a thing is and when to use it              | the concept page                              |
| Fields, defaults, ranges, statuses, limits      | the reference page                            |
| Commands and flags                              | the command reference, generated from the CLI |
| How it works inside, and why                    | the architecture page                         |
| What is lost or keeps running when a part fails | `architecture/failures`                       |
| What is encrypted, and who can read or do what  | `architecture/security`, `reference/roles`    |
| The steps to a result                           | the guide                                     |

When code changes a command, a field, a limit, or what a part does, the same change updates the page that owns the fact.

## Sentences

Write to a colleague who knows Linux and containers and doesn't know Capsid.
Use "you", the present tense, the active voice, and contractions.
The spelling is American, with a comma before the last "and" of a list.

- One idea a sentence, and at most two facts.
  Split chains of "which", "and", and semicolons.
- One sentence a line in the source, so that a diff shows what changed.
- Start with what the reader does or gets.
  The reason comes after it, in one or two sentences, or as a link to the architecture tab.
- Use the exact verb.

    | Don't write                                     | Write                                               |
    | ----------------------------------------------- | --------------------------------------------------- |
    | the sandbox goes on, carries on                 | it continues, resumes, or keeps running             |
    | the sandbox goes, goes away                     | it's removed, stopped, or it expires                |
    | the command takes the role `admin`              | the command needs the role `admin`                  |
    | brings the hosts to what the file says          | installs and configures the hosts to match the file |
    | the file says, the page wants                   | the file sets, you need                             |
    | the replica is up, comes up                     | the replica is running, is ready, starts            |
    | lets go of the claim                            | releases the claim                                  |
    | has the GPU alone, by itself                    | has exclusive use of the GPU, automatically         |
    | the host answers with 409 when it stops nothing | if no stop is pending, the status is 409            |

- Name what you mean when "it", "that", "one", or "them" could stand for two things.
  Repeat the noun; a reader doesn't mind.
- Give numbers with units: "3 to 4 seconds", not "a second or two", and never "soon", "large", or "fast".
- Leave out "just", "simply", "really", "easily", "of course", and "note that".
- Leave out history.
  "Now", "no longer", and "new" tell the reader about an old version that they don't have.
- Leave out jokes, slogans, and remarks about the text: "all roads lead to the proxy", "the trick is", "let's", "as we'll see".
- Don't end a section by repeating it.
- Don't answer an objection that nobody made.
  "It's not just a cache, it's …" becomes a sentence about what it is.
- Lists have as many items as there are, not three.
- Use a colon, a comma, or a period where a dash would only add weight.
- Bold is for a word where it is defined, and for the few section labels that a page's kind gives you below.

| Before                                                                                                                         | After                                                                                                                                             |
| ------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| What runs on a withdrawn GPU goes on, and nothing new starts there.                                                            | Programs that already use a withdrawn GPU keep running. No new ones start on it.                                                                  |
| It keeps serving while it hands over its work, then answers with `POST /v1/self/stop`, and the stop goes on.                   | The replica keeps serving while it hands over its work. It then calls `POST /v1/self/stop`, and Capsid stops it.                                  |
| The leader reassigns a shard that has no owner, whose owner's attempt ended, or whose owner's worker is silent for 20 seconds. | The leader reassigns a shard when it has no owner, when the owner's attempt has ended, or when the owner's worker has been silent for 20 seconds. |
| If a budget with `:stop` did this, it goes on by itself when the month ends.                                                   | If a budget with `:stop` suspended the project, the project resumes automatically when the next month begins.                                     |

## Names

Use one name for each thing, on every page.
Explain a Capsid word where a page first uses it, or link it to its concept page.

| Write                            | For                                                                                                 | Don't write                                            |
| -------------------------------- | --------------------------------------------------------------------------------------------------- | ------------------------------------------------------ |
| sandbox                          | the isolated place where a program runs, whatever the runtime; the everyday word                    | container or VM, unless the page is about that runtime |
| instance                         | the record with an ID that `capsid ps` lists; it exists before the program starts and after it ends |                                                        |
| attempt                          | one start of an instance                                                                            | try, launch                                            |
| replica                          | one instance of a service or of a script host                                                       | copy                                                   |
| VM                               | a Firecracker sandbox, where the difference matters                                                 | microVM, except on the first page                      |
| host                             | a Linux machine that runs Capsid                                                                    | server, machine, box, node                             |
| node                             | a host's record in a cluster, as in `capsid cluster nodes` and `--node`                             |                                                        |
| your machine                     | the reader's own computer                                                                           | laptop, client                                         |
| server                           | a program that answers requests                                                                     |                                                        |
| the daemon                       | the Capsid process on a host                                                                        | the service                                            |
| controller, worker, edge         | what a daemon does in a cluster                                                                     | master, agent                                          |
| the leader                       | the controller that makes changes at the moment                                                     | the leading controller                                 |
| workload                         | a service, a job, or a system service that a manifest describes                                     | app, deployment                                        |
| manifest                         | the TOML file of a workload                                                                         | spec, config                                           |
| remove                           | taking away a record or data, as `rm` does                                                          | delete, except for files and HTTP `DELETE`             |
| pull, prepare, import            | getting an image, turning it into a disk, and taking it from a file                                 | download                                               |
| sign in                          | what a person does                                                                                  | log in, except in `capsid login`                       |
| filesystem, host name, read-only |                                                                                                     | file system, hostname, read only                       |

Headings, titles, and table heads are in sentence case.
Product names keep their own spelling: Firecracker, gVisor, Docker, SQLite, PostgreSQL, JavaScript, TypeScript, WebSocket.

## Kinds of page

The site has four tabs.
A page has one job, and the tab decides which.
If a page needs a part that belongs to another kind, move that part and link to it.

The lengths are what a reader gets through, not a target, and code blocks don't count.
A page that is much longer usually has two jobs.

### Concepts: what is it?

In `(start)/concepts`, 300 to 800 words.

1. What it is and what it's for, in one or two sentences.
2. One example that shows it, with a command or a file.
3. How it behaves: what is kept, what happens on failure, what it can't do.
4. At most the one limit that a reader meets first.
5. **Next**: the guide, the reference, and the architecture page.

### Guides: how do I get this result?

In `guides`, as long as the result needs.
Most readers come from a search engine, open one guide, and have never seen Capsid.

**The title** starts with a verb and names the result in the words that such a reader would search for.
It names the tools they know, such as SQLite, Playwright, or AWS, and no Capsid word that they don't.

| Don't write                       | Write                                                |
| --------------------------------- | ---------------------------------------------------- |
| Build a database on a ledger      | Build a replicated SQLite database in Python         |
| Build a database without a leader | Build a key-value store with quorum reads and writes |
| Test on a GPU you don't have      | Run CUDA tests on a remote GPU                       |
| Go back to an earlier image       | Roll back an image to an earlier version             |

**A guide is complete.**
It starts in an empty directory and ends with the result, and a reader needs no other page to follow it.

- It never starts with "do this other guide first".
  If two guides need the same program, set-up, or explanation, both have it.
  Only the set-up of a host or a cluster is a link.
- Every file that the reader saves is in the page, whole.
  Nobody has to clone the repository.
- It explains each Capsid word in a sentence where it first uses it, and links it for those who want more.
- It says why, not only what: what the program would get wrong without this step.

1. The result, in one or two sentences.
2. **Before you start**: what the steps need.
   Name the runtime, the number of hosts, tools, images, secrets, the role, and an edge or a network API.
   Start with the host that runs Capsid, and link the installation, since many readers come from a search engine and have neither.
3. The steps, each under a heading that says what the reader does.
   Each has a command or a file, the output to expect, and what to look at in it.
4. **Clean up**: commands that remove everything the guide made, in an order that works.
5. **Next**: two to four links.

A guide works from top to bottom on a host that was installed as the installation page says.
It uses names that no other guide uses, and shows no more options than the result needs.
Alternatives and lists of rules belong in the reference.

### Reference: what are the rules?

In `reference`, up to 2,500 words.

1. What it describes and which command or API reads it, in one sentence.
2. A complete example that is valid.
3. Tables of fields, in the order of the file, required ones first.
4. **Rules**: a list under each table with what fields exclude or need, and what a later change can't do.
5. What the program or the client sees: states, statuses, output.
6. **Access** and **Limits**.

Field tables have four columns:

| Field              | Default             | Range                                    | Meaning                                          |
| ------------------ | ------------------- | ---------------------------------------- | ------------------------------------------------ |
| `name`             | required            | 1 to 63 characters                       | The workload's name in its project               |
| `standby`          | `"none"`            | `none`, `asleep`, `always`               | When a second worker keeps a copy of the sandbox |
| `standby_every_ms` | 300,000 (5 minutes) | 60,000 to 86,400,000 (1 minute to 1 day) | The time between two saves                       |
| `command`          | none                |                                          | The program to run instead of the image's        |

- **Default** is a value, `required`, or `none`.
- **Range** has both ends, or all the values.
  Leave it empty if there is no limit beyond the type.
- Numbers are in the field's own unit, with the readable form in parentheses from a minute up.
- **Meaning** is one sentence about that field.
  A rule that names another field goes under **Rules**.

Tables of methods, routes, and statuses have the columns they need, with the same names on every page: "Method" or "Route", "Input", "Returns", "Meaning".

### Architecture: how does it work, and why?

In `architecture`, up to 2,500 words.

1. The short answer.
2. The steps in order, with a diagram if several parts take turns.
3. Why it's done this way, where another way would seem natural.
4. What happens when a part fails.
5. **Where the code is**: a table of crates and modules.

Name crates and modules there, and keep the names of functions, fields, and constants out of the text.

## The parts of a page

**Frontmatter.**
`title` is short enough for the sidebar.
`description` is one sentence of at most 160 characters that says what the page answers, for search results; it isn't a list of the sections.

**First paragraph.**
It says what the reader gets here.
A page never starts with a heading or a table, and never with "This page describes".

**Headings.**
A heading says what is under it: "What counts as idle", not "Good to know" or "Details".
Changing one changes its anchor, so run `scripts/check_docs.py` afterwards.

**Links.**
Link the words that name the target: "see [Roles](/docs/reference/roles)", never "click here".
Link a page once in a section.

**Code.**

| Fence                                  | For                                               |
| -------------------------------------- | ------------------------------------------------- |
| `sh`                                   | commands the reader runs, without a prompt        |
| `txt`                                  | output, log lines, and messages                   |
| `toml title="web.toml"`                | a file the reader saves; the title is its name    |
| `toml`                                 | a part of a file shown before, or of any manifest |
| `python`, `js`, `ts`, `json`, `sql`, … | code; with a title if the reader saves it         |
| `mermaid`                              | a diagram                                         |

- A command and its output are two blocks.
- `capsid.toml` is the file of `capsid dev`, `cluster.toml` the file of `capsid cluster up`, and `script.toml` a script's; a manifest is named after its workload.
- Long commands break with `\` and an indent of two spaces.
- Comments in code say what the next line can't.

**Programs from `examples/`.**
A program that the suites test is in `examples/`, and a page shows it from there, so the two can't differ:

```mdx
<include cwd lang="python" meta='title="sql.py"'>
    ../../examples/databases/sql.py
</include>
```

The path starts at `www/docs`.
A block that is taller than the screen scrolls, and its button copies all of it, so show a whole program once, and then explain its parts with excerpts of a few lines.

**Placeholders and example values.**
A placeholder is in capitals and names the thing, and the text before it says where the value comes from.

| Placeholder                                                       | Stands for                                   |
| ----------------------------------------------------------------- | -------------------------------------------- |
| `NODE`                                                            | a node's ID, from `capsid cluster nodes`     |
| `INSTANCE`, `CALL_ID`, `NETWORK_ID`, `SNAPSHOT_ID`, `FAULT_ID`, … | an ID that a command printed                 |
| `BUNDLE_ID`                                                       | a digest that `capsid bundle import` printed |
| `KEY`, `TOKEN`                                                    | a secret                                     |
| `VERSION`                                                         | a release                                    |

| Example value                                       | For                                     |
| --------------------------------------------------- | --------------------------------------- |
| `example.com`, `capsid.example.com`, `acme.example` | host names                              |
| `203.0.113.0/24`, `2001:db8::/32`                   | public addresses                        |
| `10.0.0.0/8`                                        | private addresses                       |
| `operator@server.example`                           | a login                                 |
| `docker.io/library/…` with a version                | public images; `latest` only to show it |

Replace IDs, addresses, host names, and digests in output, and shorten them with `…` only where the length would break the layout.

**Callouts.**
Only for losing data and for security.
Everything else is text.

**Diagrams.**
Draw the parts that take turns, at most seven of them, and say the same in the text, since a diagram can't be searched.

## An example of each kind

A guide in the shape above:

````mdx
---
title: Schedule cron jobs
description: Run a Docker image on a cron schedule on your own server, with a time limit and retries.
---

In this guide, a command from a Docker image runs on your own Linux host every night at three, in a small VM.
It may take ten minutes, and runs again if it fails.

## Before you start

You need a Linux host with [Capsid](/docs/installation).
Run the commands there in a root shell, which `sudo -i` opens.

## Write the job

A [job](/docs/concepts/jobs) is a program that runs until it's done, and a file describes it:

```toml title="nightly.toml"
name = "nightly"
kind = "job"
image = "docker.io/library/alpine:3.22"
argv = ["/bin/sh", "-c", "date; wget -qO /dev/null https://example.com"]
egress = "public"

[job]
schedule = "0 3 * * *"
timezone = "Europe/Berlin"
timeout_ms = 600000
retry = "on_failure"
max_attempts = 3
```

If a run hasn't finished when the next one is due, Capsid skips the next one.
Set `concurrency = "queue"` to run it afterwards.

## Deploy it

```sh
capsid deploy nightly.toml
```

Deploying also runs the job once, so you see at once whether it works.

## Clean up

```sh
capsid workload rm nightly
```

## Next

- [Run a batch of jobs in parallel](/docs/guides/run-a-batch-of-jobs)
- [`[job]` in the manifest](/docs/reference/manifest#jobs)
````

A concept starts like this:

```mdx
A pool keeps sandboxes started and waiting, so that a claim gets a running one instead of waiting for a start.
Use one when you start many short-lived sandboxes from the same image, such as one for each request of an agent.
```

An architecture page starts with the answer, not with the problem:

```mdx
Three controllers keep the same SQLite database.
One of them, the leader, makes every change, and a change counts once a majority has it on disk.
If the leader dies, the other two elect a new one in three to four seconds.
```

## Before you publish

- Run the commands of a guide in order, on a fresh host that isn't your development machine, and paste the output from there.
- Read the page once as somebody who came from a search and knows nothing that another page explained.
- Run `just lint`, which checks what a script can:
    - links and anchors;
    - that the command reference matches the CLI;
    - that the indexes list the pages of the sidebar;
    - descriptions, code fences, section names, and the phrases that this guide replaces.
      A phrase that has to stay gets `{/* docs-allow: PHRASE -- REASON */}` on the line before it.
- `just docs-cli` writes the command reference again after a change to a command or its help.
  Don't edit those pages by hand; change the help text.
- To add a page, create the file, add it to the folder's `meta.json`, and add a line to the tab's index.
  To move one, change the links to it in the same commit; there are no redirects.
