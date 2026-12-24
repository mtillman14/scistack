/**
 * PathInput key patterns — what a `{key}` placeholder matches on disk
 * (`scifor.PathInput(key_regex=)`), e.g. `subject = 'R2_\d{3}'` so a subject
 * holding the `_` delimiter is captured whole, or `speed = '[A-Za-z]+'` to
 * split an adjacent `{speed}{trial}`. Shape, exactly as the backend serves and
 * accepts it: `{key: pattern}`. An aliased key also matches its declared
 * spellings, then canonicalizes (scifor `_key_pattern`).
 *
 * The type only: merging an edit is the backend's
 * (path_input_service.merged_declaration), and so is VALIDATION: a pattern that does not compile or
 * has a capturing group is refused by scifor's `key_regex_pattern_error` when
 * the declaration is written, and the panel shows that refusal — one owner
 * for the rule (CLAUDE.md NOTE 4), as with pathInputAliases.ts.
 */

export type PathInputKeyRegex = Record<string, string>
