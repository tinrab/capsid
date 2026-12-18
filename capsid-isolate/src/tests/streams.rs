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
async fn test_a_source_is_pulled_as_chunks_are_read() -> Result {
    holds(
        r#"let pulled = 0;
        const stream = new ReadableStream({
            pull(controller) {
                controller.enqueue(++pulled);
                if (pulled === 4) controller.close();
            },
        }, { highWaterMark: 0 });
        const reader = stream.getReader();
        check("locked", stream.locked);
        await new Promise((resolve) => setTimeout(resolve, 5));
        check("idle", pulled === 0);
        check("first", (await reader.read()).value === 1 && pulled === 1);
        check("second", (await reader.read()).value === 2 && pulled === 2);
        reader.releaseLock();
        check("rest", (await all(stream)).join() === "3,4");
        check("end", (await stream.getReader().read()).done);"#,
    )
    .await
}

#[tokio::test]
async fn test_a_writer_waits_for_its_sink() -> Result {
    holds(
        r#"const written = [];
        let release;
        const stream = new WritableStream({
            write(chunk) {
                written.push(chunk);
                return new Promise((resolve) => { release = resolve; });
            },
            close() { written.push("closed"); },
        });
        const writer = stream.getWriter();
        await writer.ready;
        const first = writer.write("a");
        const second = writer.write("b");
        const closed = writer.close();
        check("full", writer.desiredSize < 1);
        await new Promise((resolve) => setTimeout(resolve, 1));
        check("one", written.join() === "a");
        release();
        await first;
        await new Promise((resolve) => setTimeout(resolve, 1));
        check("two", written.join() === "a,b");
        release();
        await second;
        await closed;
        check("closed", written.join() === "a,b,closed");"#,
    )
    .await
}

#[tokio::test]
async fn test_a_slow_branch_of_a_tee_still_gets_every_chunk() -> Result {
    holds(
        r#"const [fast, slow] = ReadableStream.from(["a", "b", "c"]).tee();
        check("fast", (await all(fast)).join() === "a,b,c");
        check("slow", (await all(slow)).join() === "a,b,c");
        let reason;
        const source = new ReadableStream({ cancel(given) { reason = given; } });
        const [left, right] = source.tee();
        const cancelled = left.cancel("l");
        check("one branch", reason === undefined);
        await right.cancel("r");
        await cancelled;
        check("both branches", reason.join() === "l,r");"#,
    )
    .await
}

#[tokio::test]
async fn test_errors_and_cancels_pass_through_a_transform() -> Result {
    holds(
        r#"const upper = () => new TransformStream({
            transform(chunk, controller) { controller.enqueue(chunk.toUpperCase()); },
        });
        check("chunks", (await all(ReadableStream.from(["a", "b"]).pipeThrough(upper()))).join() === "A,B");
        const broken = new ReadableStream({
            start(controller) { controller.enqueue("a"); },
            pull(controller) { controller.error(new Error("boom")); },
        });
        const error = await thrown(all(broken.pipeThrough(upper())));
        check("error", error?.message === "boom");
        let reason;
        const endless = new ReadableStream({
            pull(controller) { controller.enqueue("x"); },
            cancel(given) { reason = given; },
        });
        const reader = endless.pipeThrough(upper()).getReader();
        check("read", (await reader.read()).value === "X");
        await reader.cancel("enough");
        await new Promise((resolve) => setTimeout(resolve, 1));
        check("cancel", reason === "enough");"#,
    )
    .await
}

#[tokio::test]
async fn test_a_pipe_ends_both_sides_unless_told_not_to() -> Result {
    holds(
        r#"const sink = () => {
            const seen = [];
            const stream = new WritableStream({
                write(chunk) { seen.push(chunk); },
                close() { seen.push("close"); },
                abort(reason) { seen.push(`abort ${reason.message ?? reason}`); },
            });
            return { seen, stream };
        };
        const plain = sink();
        await ReadableStream.from(["a"]).pipeTo(plain.stream);
        check("close", plain.seen.join() === "a,close");
        const open = sink();
        await ReadableStream.from(["a"]).pipeTo(open.stream, { preventClose: true });
        check("preventClose", open.seen.join() === "a" && !open.stream.locked);

        const failing = () => new ReadableStream({ start(controller) { controller.error(new Error("boom")); } });
        const aborted = sink();
        check("source error", (await thrown(failing().pipeTo(aborted.stream)))?.message === "boom");
        check("abort", aborted.seen.join() === "abort boom");
        const kept = sink();
        await thrown(failing().pipeTo(kept.stream, { preventAbort: true }));
        check("preventAbort", kept.seen.length === 0);

        let cancelled;
        const source = () => new ReadableStream({
            pull(controller) { controller.enqueue("x"); },
            cancel(reason) { cancelled = reason; },
        });
        const refusing = () => new WritableStream({ write() { throw new Error("full"); } });
        check("sink error", (await thrown(source().pipeTo(refusing())))?.message === "full");
        check("cancel", cancelled?.message === "full");
        cancelled = undefined;
        await thrown(source().pipeTo(refusing(), { preventCancel: true }));
        check("preventCancel", cancelled === undefined);

        const controller = new AbortController();
        const stopped = sink();
        const piped = new ReadableStream({ cancel(reason) { cancelled = reason; } })
            .pipeTo(stopped.stream, { signal: controller.signal });
        controller.abort(new Error("stop"));
        check("signal", (await thrown(piped))?.message === "stop");
        check("signal reaches both", cancelled?.message === "stop" && stopped.seen.join() === "abort stop");"#,
    )
    .await
}

#[tokio::test]
async fn test_leaving_an_iteration_cancels_the_stream() -> Result {
    holds(
        r#"let cancelled = false;
        const source = () => new ReadableStream({
            pull(controller) { controller.enqueue("x"); },
            cancel() { cancelled = true; },
        });
        for await (const _ of source()) break;
        check("break", cancelled);
        cancelled = false;
        const kept = source();
        for await (const _ of kept.values({ preventCancel: true })) break;
        check("preventCancel", !cancelled && !kept.locked);"#,
    )
    .await
}

#[tokio::test]
async fn test_a_byte_stream_takes_views_and_has_no_byob_reader() -> Result {
    holds(
        r#"let refused;
        const stream = new ReadableStream({
            type: "bytes",
            start(controller) {
                try { controller.enqueue("text"); } catch (error) { refused = error; }
                controller.enqueue(new Uint16Array([1, 2]));
                controller.close();
            },
        });
        check("string", refused instanceof TypeError);
        const error = await thrown((async () => stream.getReader({ mode: "byob" }))());
        check("byob", error instanceof TypeError && error.message.includes("BYOB"));
        const [chunk] = await all(stream);
        check("bytes", chunk instanceof Uint8Array && chunk.length === 4);"#,
    )
    .await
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

#[tokio::test]
async fn test_text_streams_join_characters_split_between_chunks() -> Result {
    holds(
        r#"const encoded = await all(
            ReadableStream.from(["a\ud83d", "\ude00", "b\ud83d"]).pipeThrough(new TextEncoderStream()),
        );
        const bytes = encoded.flatMap((chunk) => [...chunk]);
        check("encoded", new TextDecoder().decode(new Uint8Array(bytes)) === "a😀b\ufffd");
        const pieces = bytes.map((byte) => new Uint8Array([byte]));
        const decoded = await all(ReadableStream.from(pieces).pipeThrough(new TextDecoderStream()));
        check("decoded", decoded.join("|") === "a|😀|b|\ufffd");
        const broken = ReadableStream.from([new Uint8Array([0xff])])
            .pipeThrough(new TextDecoderStream("utf-8", { fatal: true }));
        check("fatal", (await thrown(all(broken))) instanceof TypeError);
        const strings = ReadableStream.from(["text"]).pipeThrough(new TextDecoderStream());
        check("strings", (await thrown(all(strings))) instanceof TypeError);"#,
    )
    .await
}
