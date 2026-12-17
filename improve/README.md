# /improve

Edit a draft in the Codex terminal composer or rewrite it from a Python script. The helper runs a separate ephemeral Codex process in a read-only sandbox. It disables shell access, web search, plugins and configured MCP servers for the rewrite.

## Standalone

Use Python 3.10 or later and a configured Codex CLI with structured output support. Run in a trusted directory. The configured provider receives the draft and any supplied context, may retain logs and may charge for the request.

```sh
printf '%s\n' '{"draft":"Summarize the two options."}' | python3 -I prompt_improver.py
```

Input is a JSON object with a required `draft` string and an optional `context` string. Output has one `text` field.

## Composer integration

Use the upstream Rust build prerequisites for [OpenAI Codex](https://github.com/openai/codex). Run from this directory with a fresh checkout of the target release.

```sh
export CODEX_IMPROVE_HELPER="$PWD/prompt_improver.py"
git clone --depth 1 --branch rust-v0.177.3 https://github.com/openai/codex.git codex
git -C codex apply --check "$PWD/improve.patch"
git -C codex apply "$PWD/improve.patch"
cd codex/codex-rs
cargo build --bin codex -p codex-cli
```

Run the built executable with the absolute helper path exported. Enter `/improve` followed by a draft in an active session. Edit the result, press Enter to send, Tab to queue or Esc to restore the draft. Shift+Tab opens the action menu. Use `/improve /goal` followed by an objective when goals are enabled.

By default the composer passes only the draft as rewrite input. Set `CODEX_IMPROVE_CONTEXT=1` to include recent exchanges and proposed plans from the active thread. Check the local CLI profile and provider before enabling context, especially with remote sessions. Set `CODEX_IMPROVE_MODEL` or `CODEX_IMPROVE_LANGUAGE` to override the CLI model or the draft language.

The patch changes Codex command dispatch, history handling and the composer to support prompt review.

## License

The helper and patch use the [Apache License, Version 2.0](LICENSE).
The patch adapts OpenAI Codex (Copyright 2025 OpenAI). It marks changes
in each affected Rust file. Keep the [upstream attribution](NOTICE)
and applicable notices with redistributed copies.
