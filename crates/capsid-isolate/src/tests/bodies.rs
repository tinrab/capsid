// Bodies that stream through a script over real connections: from its client
// to it, from it to its client, and from the servers it calls.

use std::sync::Arc;

use capsid_core::testing::Result;
use capsid_model::script::SCRIPT_HEADER;
use hyper::body::Bytes;
use reqwest::{Method, RequestBuilder, Response};
use tokio::{net::TcpListener, time};

use crate::{
    server,
    tests::{
        ANSWER_TIMEOUT,
        durables::{Host, host},
    },
};

// A host whose control port listens on loopback, and its client.
struct Served {
    address: String,

    client: reqwest::Client,

    _host: Host,
}

async fn serve(handler: &str) -> Result<Served> {
    let host = host(&format!(
        "export class Room {{}}\nexport default {{ {handler} }};"
    ))?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("http://{}", listener.local_addr()?);
    tokio::spawn(server::serve(listener, Arc::clone(&host.catalog)));
    Ok(Served {
        address,
        client: reqwest::Client::builder()
            .no_proxy()
            .tls_certs_only([])
            .build()?,
        _host: host,
    })
}

impl Served {
    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.address))
            .header(SCRIPT_HEADER, "test")
    }

    async fn get(&self, path: &str) -> Result<Response> {
        let sent = self.request(Method::GET, path).send();
        Ok(time::timeout(ANSWER_TIMEOUT, sent).await??)
    }
}

async fn piece(response: &mut Response) -> Result<Option<String>> {
    let piece = time::timeout(ANSWER_TIMEOUT, response.chunk()).await??;
    Ok(piece.map(|piece| String::from_utf8_lossy(&piece).into_owned()))
}

#[tokio::test]
async fn test_a_broken_stream_never_looks_whole() -> Result {
    let served = serve(
        r#"fetch(request) {
            const { pathname } = new URL(request.url);
            let count = 0;
            return new Response(new ReadableStream({
                async pull(controller) {
                    if (++count <= 2) return controller.enqueue(new TextEncoder().encode(`${count}`));
                    await new Promise((resolve) => setTimeout(resolve, 20));
                    if (pathname === "/throws") throw new Error("boom");
                    if (pathname === "/text") return controller.enqueue("text");
                    for (;;) {}
                },
            }));
        }"#,
    )
    .await?;
    for path in ["/throws", "/text", "/spins"] {
        let response = served.get(path).await?;
        assert_eq!(response.status(), 200);
        let mut response = response;
        assert_eq!(piece(&mut response).await?.as_deref(), Some("1"), "{path}");
        assert_eq!(piece(&mut response).await?.as_deref(), Some("2"), "{path}");
        assert!(piece(&mut response).await.is_err(), "{path} ended whole");
    }
    Ok(())
}

#[tokio::test]
async fn test_bodies_pass_through_a_script_both_ways() -> Result {
    let served = serve(&format!(
        r#"async fetch(request) {{
            const {{ origin, pathname }} = new URL(request.url);
            switch (pathname) {{
                case "/count": {{
                    let bytes = 0;
                    for await (const piece of request.body) bytes += piece.length;
                    return new Response(`${{bytes}}`);
                }}
                case "/echo":
                    return new Response(request.body);
                case "/whole":
                    try {{ return new Response(await request.text()); }}
                    catch (error) {{ return new Response(error.message); }}
                case "/upload": {{
                    const body = ReadableStream.from(["a", "b", "c"]).pipeThrough(new TextEncoderStream());
                    return fetch(`${{origin}}/echo`, {{
                        method: "PUT",
                        headers: {{ "{SCRIPT_HEADER}": "test" }},
                        body,
                    }});
                }}
                case "/failed": {{
                    const body = new ReadableStream({{ pull() {{ throw new Error("no more"); }} }});
                    try {{
                        await fetch(`${{origin}}/count`, {{
                            method: "PUT", headers: {{ "{SCRIPT_HEADER}": "test" }}, body,
                        }});
                    }} catch (error) {{ return new Response(error.message); }}
                }}
                case "/clone": {{
                    const copy = request.clone();
                    return new Response(`${{await request.text()}} ${{await copy.text()}}`);
                }}
            }}
        }}"#
    ))
    .await?;
    let large = vec![b'x'; 33 << 20];
    let post = async |path: &str, body: Vec<u8>| -> Result<Bytes> {
        let sent = served.request(Method::POST, path).body(body).send();
        Ok(time::timeout(ANSWER_TIMEOUT, sent).await??.bytes().await?)
    };
    assert_eq!(
        post("/count", large.clone()).await?,
        large.len().to_string()
    );
    assert_eq!(
        post("/echo", large[..2 << 20].to_vec()).await?,
        large[..2 << 20]
    );
    assert_eq!(
        post("/whole", large).await?,
        "the body is larger than 33554432 bytes; read it as a stream"
    );
    assert_eq!(post("/upload", Vec::new()).await?, "abc");
    assert_eq!(post("/failed", Vec::new()).await?, "no more");
    assert_eq!(post("/clone", b"both".to_vec()).await?, "both both");
    Ok(())
}
