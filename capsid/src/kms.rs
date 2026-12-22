use std::{
    fs,
    io::{self, Read, Write},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{len_u64, millis, units::SECOND_MS};
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, Name, RequestId,
    api::route,
    kms::{Answer, KeySpec, KeyType, KeyUpdate, KmsKey, MAX_SEALED_BYTES, Operation},
};
use clap::{Args, Subcommand};

use crate::{
    cli::parse,
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Creates a key that never leaves the leader")]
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
            help = "Adds a version this often, at least once a day, such as 90d"
        )]
        rotate_every: Option<Duration>,
    },

    Ls,

    Inspect {
        name: String,
    },

    #[command(about = "Adds a version, which new operations use")]
    Rotate {
        name: String,
    },

    #[command(about = "Changes how a key rotates, or deletes its old versions")]
    Set(SetArgs),

    #[command(about = "Removes a key; what it encrypted can no longer be decrypted")]
    Rm {
        name: String,
    },

    #[command(about = "Encrypts the input and prints the ciphertext")]
    Encrypt(SealArgs),

    #[command(about = "Decrypts a ciphertext from the input and writes the plaintext")]
    Decrypt(SealArgs),

    #[command(about = "Encrypts a ciphertext from the input again under the newest version")]
    Rewrap(SealArgs),

    #[command(about = "Prints a new 256-bit key in base64 and its ciphertext under the key")]
    DataKey {
        name: String,

        #[command(flatten)]
        context: ContextArgs,
    },

    #[command(about = "Signs the input and prints the signature")]
    Sign(DataArgs),

    #[command(about = "Checks a signature of the input; exits 1 when it doesn't hold")]
    Verify {
        #[command(flatten)]
        data: DataArgs,

        #[arg(long)]
        signature: String,
    },

    #[command(about = "Prints the public key of an ecdsa-p256 or ed25519 key in PEM")]
    PublicKey {
        name: String,
    },
}

#[derive(Args)]
pub(crate) struct SetArgs {
    name: String,

    #[arg(long, value_parser = parse::duration, conflicts_with = "manual_rotation")]
    rotate_every: Option<Duration>,

    #[arg(long, help = "Stops rotating on a period")]
    manual_rotation: bool,

    #[arg(
        long,
        requires = "yes",
        help = "Deletes the versions below it, so what they encrypted can't be decrypted"
    )]
    min_decrypt_version: Option<u32>,

    #[arg(long, help = "Confirms deleting versions")]
    yes: bool,
}

#[derive(Args)]
pub(crate) struct DataArgs {
    name: String,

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

fn when(ms: Option<u64>) -> String {
    ms.map_or_else(|| "manual".to_owned(), |ms| format!("{}s", ms / SECOND_MS))
}

async fn operate(client: &Client, name: &str, operation: &Operation) -> Result<Answer> {
    Ok(client.post(&route::kms_key_use(name), operation).await?)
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
            output.describe(&key)?;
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
                        when(key.rotate_every_ms)
                    ),
                );
            }

            output.table(&keys, table)?;
        }
        Command::Inspect { name } => {
            let key: KmsKey = client.get(&route::kms_key(&name)).await?;
            output.describe(&key)?;
        }
        Command::Rotate { name } => {
            let request = IdempotentRequest {
                request_id: RequestId::new(),
            };
            let key: KmsKey = client.post(&route::kms_key_rotate(&name), &request).await?;
            output.describe(&key)?;
        }
        Command::Set(args) => {
            let update = KeyUpdate {
                rotate_every_ms: args.rotate_every.map(millis),
                manual_rotation: args.manual_rotation,
                min_decrypt_version: args.min_decrypt_version,
            };
            let key: KmsKey = client.post(&route::kms_key(&args.name), &update).await?;
            output.describe(&key)?;
        }
        Command::Rm { name } => {
            let key: KmsKey = client.post_empty(&route::kms_key_remove(&name)).await?;
            output.describe(&key)?;
        }
        Command::Encrypt(SealArgs { data, context }) => {
            let operation = Operation::Encrypt {
                plaintext: data.read()?,
                context: context.bytes(),
            };
            let answer = operate(client, &data.name, &operation).await?;
            let Answer::Ciphertext { ciphertext } = &answer else {
                return Err(unexpected(&answer));
            };
            output.show(&answer, |out| writeln!(out, "{ciphertext}"))?;
        }
        Command::Rewrap(SealArgs { data, context }) => {
            let operation = Operation::Rewrap {
                ciphertext: data.text()?,
                context: context.bytes(),
            };
            let answer = operate(client, &data.name, &operation).await?;
            let Answer::Ciphertext { ciphertext } = &answer else {
                return Err(unexpected(&answer));
            };
            output.show(&answer, |out| writeln!(out, "{ciphertext}"))?;
        }
        Command::Decrypt(SealArgs { data, context }) => {
            let operation = Operation::Decrypt {
                ciphertext: data.text()?,
                context: context.bytes(),
            };
            let answer = operate(client, &data.name, &operation).await?;
            let Answer::Plaintext { plaintext } = &answer else {
                return Err(unexpected(&answer));
            };
            output.show(&answer, |out| out.write_all(plaintext))?;
        }
        Command::DataKey { name, context } => {
            let operation = Operation::DataKey {
                context: context.bytes(),
            };
            let answer = operate(client, &name, &operation).await?;
            output.describe(&answer)?;
        }
        Command::Sign(data) => {
            let operation = Operation::Sign {
                message: data.read()?,
            };
            let answer = operate(client, &data.name, &operation).await?;
            let Answer::Signature { signature } = &answer else {
                return Err(unexpected(&answer));
            };
            output.show(&answer, |out| writeln!(out, "{signature}"))?;
        }
        Command::Verify { data, signature } => {
            let operation = Operation::Verify {
                message: data.read()?,
                signature,
            };
            let answer = operate(client, &data.name, &operation).await?;
            let Answer::Verified { valid } = answer else {
                return Err(unexpected(&answer));
            };
            output.show(&answer, |out| {
                writeln!(out, "{}", if valid { "valid" } else { "invalid" })
            })?;
            if !valid {
                return Ok(ExitCode::FAILURE);
            }
        }
        Command::PublicKey { name } => {
            let answer = operate(client, &name, &Operation::PublicKey).await?;
            let Answer::PublicKey { public_key, .. } = &answer else {
                return Err(unexpected(&answer));
            };
            output.show(&answer, |out| out.write_all(public_key.as_bytes()))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
