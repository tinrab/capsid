use std::{
    fs,
    io::{self, Read, Write},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{len_u64, millis};
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, Name, Selector,
    api::route,
    kms::{Answer, KeySpec, KeyType, KeyUpdate, KmsKey, MAX_SEALED_BYTES, Operation},
};
use clap::{Args, Subcommand};

use crate::{
    cli::{ConfirmArgs, RequestArgs, TargetArgs, parse},
    output::{Output, Table, span},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a key that never leaves the leader")]
    Create {
        name: Name,

        #[arg(
            long = "type",
            help = "aes256-gcm to encrypt, or ecdsa-p256, ed25519, or hmac-sha256 to sign"
        )]
        key_type: KeyType,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "Add a version this often, at least once a day, such as 90d"
        )]
        rotate_every: Option<Duration>,
    },

    #[command(about = "List the keys")]
    Ls,

    #[command(about = "Show a key with its versions")]
    Inspect(TargetArgs),

    #[command(about = "Add a version, which new operations use")]
    Rotate {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Change how a key rotates, or delete its old versions")]
    Set(SetArgs),

    #[command(
        about = "Remove a key, which needs --yes; what it encrypted can no longer be decrypted"
    )]
    Rm {
        target: Selector,

        #[command(flatten)]
        confirm: ConfirmArgs,
    },

    #[command(about = "Encrypt the input and print the ciphertext")]
    Encrypt(SealArgs),

    #[command(about = "Decrypt a ciphertext from the input and write the plaintext")]
    Decrypt(SealArgs),

    #[command(about = "Encrypt a ciphertext from the input again under the newest version")]
    Rewrap(SealArgs),

    #[command(about = "Print a new 256-bit key in base64 and its ciphertext under the key")]
    DataKey {
        target: Selector,

        #[command(flatten)]
        context: ContextArgs,
    },

    #[command(about = "Sign the input and print the signature")]
    Sign(DataArgs),

    #[command(about = "Check a signature of the input; the exit code is 1 when it doesn't hold")]
    Verify {
        #[command(flatten)]
        data: DataArgs,

        #[arg(long, help = "The signature to check")]
        signature: String,
    },

    #[command(about = "Print the public key of an ecdsa-p256 or ed25519 key in PEM")]
    PublicKey(TargetArgs),
}

#[derive(Args)]
pub(crate) struct SetArgs {
    target: Selector,

    #[arg(long, value_parser = parse::duration, conflicts_with = "manual_rotation", help = "Rotate the key on this period, such as 90d")]
    rotate_every: Option<Duration>,

    #[arg(long, help = "Stop rotating on a period")]
    manual_rotation: bool,

    #[arg(
        long,
        help = "Delete the versions below it, which needs --yes; what they encrypted can no longer be decrypted"
    )]
    min_decrypt_version: Option<u32>,

    #[command(flatten)]
    confirm: ConfirmArgs,
}

#[derive(Args)]
pub(crate) struct DataArgs {
    target: Selector,

    #[arg(long, help = "A file to read; without it, stdin")]
    input: Option<PathBuf>,
}

#[derive(Args)]
pub(crate) struct ContextArgs {
    #[arg(
        long,
        help = "Text bound into a ciphertext, which decrypting must name again"
    )]
    encryption_context: Option<String>,
}

impl ContextArgs {
    fn bytes(&self) -> Vec<u8> {
        self.encryption_context
            .as_ref()
            .map_or_else(Vec::new, |text| text.as_bytes().to_vec())
    }
}

#[derive(Args)]
pub(crate) struct SealArgs {
    #[command(flatten)]
    data: DataArgs,

    #[command(flatten)]
    context: ContextArgs,
}

impl DataArgs {
    fn read(&self) -> Result<Vec<u8>> {
        let mut data = Vec::new();
        // The leader checks each operation's own limit; this only bounds the read.
        let limit = MAX_SEALED_BYTES + 1;
        match &self.input {
            Some(path) => fs::File::open(path)?.take(limit).read_to_end(&mut data)?,
            None => io::stdin().lock().take(limit).read_to_end(&mut data)?,
        };

        if len_u64(data.len()) > MAX_SEALED_BYTES {
            return Err(Error::invalid(
                "the input is too large for a KMS operation; encrypt more through a data key",
            ));
        }
        Ok(data)
    }

    // A ciphertext or signature, without the line end a file or pipe adds.
    fn text(&self) -> Result<String> {
        let data = self.read()?;
        let text = String::from_utf8(data)
            .map_err(|error| Error::invalid("the input isn't text").with_source(error))?;
        Ok(text.trim_end().to_owned())
    }
}

async fn operate(client: &Client, target: &Selector, operation: &Operation) -> Result<Answer> {
    Ok(client.post(&route::kms_key_use(target), operation).await?)
}

fn unexpected(answer: &Answer) -> Error {
    Error::internal(format!("the leader answered with {answer:?}"))
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            key_type,
            rotate_every,
        } => {
            let spec = KeySpec {
                name,
                key_type,
                rotate_every_ms: rotate_every.map(millis),
            };
            let key: KmsKey = client.post(route::KMS_KEYS, &spec).await?;
            output.line(&key, &key.name)?;
        }
        Command::Ls => {
            let keys: Vec<KmsKey> = client.get(route::KMS_KEYS).await?;
            let mut table = Table::listing(client, "NAME\tTYPE\tVERSION\tMINIMUM\tROTATES").await?;
            for key in &keys {
                table.project_row(
                    key.project,
                    format_args!(
                        "{}\t{}\t{}\t{}\t{}",
                        key.name,
                        key.key_type,
                        key.version,
                        key.min_decrypt_version,
                        key.rotate_every_ms
                            .map_or_else(|| "manual".to_owned(), span)
                    ),
                );
            }

            output.table(&keys, table)?;
        }
        Command::Inspect(args) => {
            let key: KmsKey = client.get(&route::kms_key(&args.target)).await?;
            output.describe(&key)?;
        }
        Command::Rotate { target, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("key rotation", output),
            };
            let key: KmsKey = client
                .post(&route::kms_key_rotate(&target), &request)
                .await?;
            output.line(&key, &key.name)?;
        }
        Command::Set(args) => {
            if args.min_decrypt_version.is_some() {
                args.confirm.require("the key's versions below that one")?;
            }

            let update = KeyUpdate {
                rotate_every_ms: args.rotate_every.map(millis),
                manual_rotation: args.manual_rotation,
                min_decrypt_version: args.min_decrypt_version,
            };
            let key: KmsKey = client.post(&route::kms_key(&args.target), &update).await?;
            output.line(&key, &key.name)?;
        }
        Command::Rm { target, confirm } => {
            confirm.require("the key with all its versions")?;
            let key: KmsKey = client.post_empty(&route::kms_key_remove(&target)).await?;
            output.line(&key, &key.name)?;
        }
        Command::Encrypt(SealArgs { data, context }) => {
            let operation = Operation::Encrypt {
                plaintext: data.read()?,
                context: context.bytes(),
            };
            let answer = operate(client, &data.target, &operation).await?;
            let Answer::Ciphertext { ciphertext } = &answer else {
                return Err(unexpected(&answer));
            };
            output.line(&answer, ciphertext)?;
        }
        Command::Rewrap(SealArgs { data, context }) => {
            let operation = Operation::Rewrap {
                ciphertext: data.text()?,
                context: context.bytes(),
            };
            let answer = operate(client, &data.target, &operation).await?;
            let Answer::Ciphertext { ciphertext } = &answer else {
                return Err(unexpected(&answer));
            };
            output.line(&answer, ciphertext)?;
        }
        Command::Decrypt(SealArgs { data, context }) => {
            let operation = Operation::Decrypt {
                ciphertext: data.text()?,
                context: context.bytes(),
            };
            let answer = operate(client, &data.target, &operation).await?;
            let Answer::Plaintext { plaintext } = &answer else {
                return Err(unexpected(&answer));
            };
            output.show(&answer, |out| out.write_all(plaintext))?;
        }
        Command::DataKey { target, context } => {
            let operation = Operation::DataKey {
                context: context.bytes(),
            };
            let answer = operate(client, &target, &operation).await?;
            output.describe(&answer)?;
        }
        Command::Sign(data) => {
            let operation = Operation::Sign {
                message: data.read()?,
            };
            let answer = operate(client, &data.target, &operation).await?;
            let Answer::Signature { signature } = &answer else {
                return Err(unexpected(&answer));
            };
            output.line(&answer, signature)?;
        }
        Command::Verify { data, signature } => {
            let operation = Operation::Verify {
                message: data.read()?,
                signature,
            };
            let answer = operate(client, &data.target, &operation).await?;
            let Answer::Verified { valid } = answer else {
                return Err(unexpected(&answer));
            };
            output.line(&answer, if valid { "valid" } else { "invalid" })?;
            if !valid {
                return Ok(ExitCode::FAILURE);
            }
        }
        Command::PublicKey(args) => {
            let answer = operate(client, &args.target, &Operation::PublicKey).await?;
            let Answer::PublicKey { public_key, .. } = &answer else {
                return Err(unexpected(&answer));
            };
            output.show(&answer, |out| out.write_all(public_key.as_bytes()))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
