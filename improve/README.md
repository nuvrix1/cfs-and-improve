<h1 align="center"><a href="https://github.com/nuvrix1/course-workflow/blob/main/docs/rights.md#readme-mascot"><img src="https://raw.githubusercontent.com/nuvrix1/course-workflow/6772d27847125b85609e429a3a9aa2395612d0a0/docs/previews/gpt-dragon.svg" width="52" align="absmiddle" alt="GPT, the white dragon girl" title="White dragon girl by ZipZipPipe · Noncommercial use"></a> /improve</h1>
<p align="center"><strong>GPT is the GOAT</strong></p>

Rewrite a draft with a separate, read-only Codex process. Your provider receives the draft and any context you include. Logging and charges may apply.

## Python

Use Python 3.10+ and a configured Codex CLI with structured output. Run from the trusted `improve/` directory.

```sh
printf '%s\n' '{"draft":"Summarize the two options."}' | python3 -I prompt_improver.py
```

Input takes a `draft` string and optional `context` string. Output is JSON with a `text` field.

## Codex composer

Install the [Codex build dependencies](https://github.com/openai/codex) and apply the patch to the matching release.

```sh
export CODEX_IMPROVE_HELPER="$PWD/prompt_improver.py"
git clone --depth 1 --branch rust-v0.177.3 https://github.com/openai/codex.git codex
git -C codex apply --check "$PWD/improve.patch"
git -C codex apply "$PWD/improve.patch"
cd codex/codex-rs
cargo build --bin codex -p codex-cli
```

Run the built CLI with the helper path exported. Type `/improve` followed by your draft. Edit the rewrite, then use Enter to send, Tab to queue, Esc to restore or Shift+Tab for more actions. With goals enabled, use `/improve /goal` followed by the objective.

By default, only the draft is sent. Set `CODEX_IMPROVE_CONTEXT=1` to include recent exchanges and plans. Override the model or language with `CODEX_IMPROVE_MODEL` or `CODEX_IMPROVE_LANGUAGE`.

The helper and patch use [Apache 2.0](LICENSE). The patch adapts OpenAI Codex (Copyright 2025 OpenAI). Keep the [NOTICE](NOTICE) and change notices when redistributing.
