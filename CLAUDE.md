# Agent Instructions

## Workflow Rules

1. **Read PLAN.md first.** At the start of every session, read `PLAN.md` to find the current state of the project.
2. **Pick the next unfinished task.** Find the first unchecked (`- [ ]`) item in `PLAN.md`. Work on that phase/step only. Do NOT skip ahead or work on later phases.
3. **One task at a time.** Complete the current step fully before moving to the next. Do not partially implement multiple steps.
4. **Mark progress.** When a step is done, update `PLAN.md` — change `- [ ]` to `- [x]` for that item.
5. **Git commit after every meaningful step.** After completing a substep (e.g., 1.1, 1.2) or a logical unit of work, stage the relevant files and commit with a clear message describing what was done. Do not batch multiple unrelated steps into one commit.
6. **Do not work beyond the current phase.** If all steps in the current phase are done, mark the phase complete and stop. The user will start a new session for the next phase if needed.
7. **Test before marking done.** If a step has a "Verify" note, run the verification before marking it complete. If verification fails, fix the issue before moving on.
8. **When making a Git commit, NEVER add Claude Code footer.**

## Reference Files

- `SPEC.md` — Full project specification (architecture, data model, pipeline design)
- `PLAN.md` — Implementation phases with checkboxes (source of truth for progress)

## Project Context

This is an Apache Iceberg learning project. Docker Compose runs MinIO (S3), Iceberg REST Catalog, and Spark. A Python generator creates fake Solana DEX trade data as Parquet, Spark ingests it into Iceberg tables, and demo scripts showcase Iceberg features (time travel, schema evolution, partition evolution).
