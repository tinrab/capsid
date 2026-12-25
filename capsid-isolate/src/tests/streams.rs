use capsid_core::testing::Result;

use crate::tests::{body, pool, respond};

// Runs `code` in a handler, where `check` records what doesn't hold and `all`
// reads a stream to its end.
async fn holds(code: &str) -> Result {
    let source = format!(
        r#"const all = async (stream) => {{
            const chunks = [];
            for await (const chunk of stream) chunks.push(chunk);
            return chunks;
        }};
        const thrown = async (promise) => {{
            try {{ await promise; }} catch (error) {{ return error; }}
            return undefined;
        }};
        export default {{
            async fetch() {{
                const failed = [];
                const check = (name, ok) => {{ if (!ok) failed.push(name); }};
                {code}
                return new Response(failed.join(","));
            }},
        }};"#
    );
    let response = respond(&pool()?, &source, "/").await?;
    assert_eq!(body(&response), "");
    Ok(())
}

#[tokio::test]
async fn test_text_split_anywhere_decodes_as_a_whole() -> Result {
    holds(
        r#"const text = "\u{feff}aé€😀\u{feff}z";
        const bytes = new TextEncoder().encode(text);
        for (const options of [{}, { fatal: true }, { ignoreBOM: true }]) {
            const whole = new TextDecoder("utf-8", options).decode(bytes);
            check("whole", whole === (options.ignoreBOM ? text : text.slice(1)));
            for (let first = 0; first <= bytes.length; first++) {
                for (let second = first; second <= bytes.length; second++) {
                    const decoder = new TextDecoder("utf-8", options);
                    const decoded =
                        decoder.decode(bytes.subarray(0, first), { stream: true }) +
                        decoder.decode(bytes.subarray(first, second), { stream: true }) +
                        decoder.decode(bytes.subarray(second));
                    check(`cut ${first} ${second}`, decoded === whole);
                }
            }
        }
        const decoder = new TextDecoder();
        check("held", decoder.decode(new Uint8Array([0xe2, 0x82]), { stream: true }) === "");
        check("cut off", decoder.decode() === "\ufffd");
        check("not a start", decoder.decode(new Uint8Array([0xe0, 0x80]), { stream: true }) === "\ufffd\ufffd");
        const strict = new TextDecoder("utf-8", { fatal: true });
        strict.decode(new Uint8Array([0xe2, 0x82]), { stream: true });
        check("fatal", (await thrown((async () => strict.decode())())) instanceof TypeError);"#,
    )
    .await
}
