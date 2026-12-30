Copied byte for byte from ai-team `contracts/common-platform/v0.1.0-draft/reward-service/events/examples/title.award.definition-exposure-changed.v1/`
at commit 777bb6c186bb2b6df9c6c8ddbb60c5bed7370a05 (D-V41-132). All 12 examples are included.

Some `invalid-*` examples are invalid only for the strict producer schema. The consumer reads more leniently:

- `invalid-unknown-visibility.json`: an unknown `visibility` string is stored as `HIDDEN` (contract rule).
- `invalid-additional-property.json`: extra `data` fields are ignored; they are neither stored nor logged.

The remaining `invalid-*` examples are rejected and go to the DLT.
