/**
 * PathInputSettingsPanel — shown in the sidebar when a PathInput node is
 * selected. Rename it, edit its template, add alternates, or declare
 * spelling aliases (`aliases = {key = {canonical = [spellings]}}` in the
 * entities file; the edits are pathInputAliases.ts, the validation is
 * scifor's PathInput). Aliases never change identity: a PathInput is its name.
 *
 * Edits rewrite its entry in the entities file (`src/scistack_entities.toml`
 * by default — never scistack.toml) via `update_path_input`
 * (docs/claude/entity-editability-model.md). Renaming goes through
 * `rename_path_input`, which also moves every canvas placement, edge and
 * note keyed by the old name, and records the rename so runs that recorded
 * the old name stay on this node (.claude/plan-pathinput-rename.md). Adding
 * alternates re-renders it as `EachOf(PathInput(...), PathInput(...))` under
 * the same name — that IS "multiple templates", not a separate concept.
 *
 * **Adding an alternate is always safe; REPLACING the primary template is
 * the one edit that can detach history.** Run history is attributed to a
 * node by content-matching its template (PathInput.to_key() records the
 * value, never the bound name), so overwriting the template would orphan
 * prior runs — D7's name-history table is what keeps that from happening,
 * but only for edits made HERE. The hint below says so, because a user
 * hand-editing source instead gets no such protection.
 *
 * A PathInput declared outside the entities file (e.g. in a MATLAB script)
 * is read-only: every edit control is greyed out up front with a banner
 * pointing at the declaration (useEntityEditability), rather than taking
 * input the write would then refuse.
 *
 * A refused write is SHOWN, never silently reverted: this panel used to
 * offer inputs wired to since-removed RPCs that no-opped on every save,
 * which read as the field reverting rather than the write being refused.
 */

import { useCallback, useEffect, useState } from 'react'
import { callBackend } from '../../api'
import { useScope } from '../../context/ScopeContext'
import type { PathInputAlternate } from '../DAG/PathInputNode'
import PanelHeader from './PanelHeader'
import {
  aliasCount,
  aliasRows,
  parseSpellings,
  withAlias,
  withoutAlias,
  type PathInputAliases,
} from './pathInputAliases'
import { withPattern, withoutPattern, type PathInputKeyRegex } from './pathInputKeyRegex'
import {
  declaredNote,
  impactSummary,
  numericCheckbox,
  type SchemaKeyTypesResponse,
  type SetSchemaKeyTypeResult,
} from './schemaKeyTypes'
import { formatLocation, isLockedForEditing } from './sourceLocation'
import { useEntityEditability, useSourceEdit } from './useSourceEdit'

interface Props {
  id: string
  label: string
  template: string
  root_folder: string | null
  aliases: PathInputAliases
  key_regex: PathInputKeyRegex
  alternate_templates: PathInputAlternate[]
}

function parseTemplateKeys(template: string): string[] {
  const matches = template.match(/\{(\w+)\}/g)
  if (!matches) return []
  return [...new Set(matches.map(m => m.slice(1, -1)))]
}

export default function PathInputSettingsPanel({ id, label, template, root_folder, aliases, key_regex, alternate_templates }: Props) {
  const { bumpGraph } = useScope()
  const [deepCopyError, setDeepCopyError] = useState('')
  const [templateDraft, setTemplateDraft] = useState(template)
  const [rootDraft, setRootDraft] = useState(root_folder ?? '')
  const [altDraft, setAltDraft] = useState('')
  const [aliasKey, setAliasKey] = useState('')
  const [aliasCanonical, setAliasCanonical] = useState('')
  const [aliasSpellings, setAliasSpellings] = useState('')
  const [patternKey, setPatternKey] = useState('')
  const [patternDraft, setPatternDraft] = useState('')
  const { submit, error, readOnlyAt, saving, clearError, lastResult } = useSourceEdit()

  // Schema-key types: the Numeric checkbox (schemaKeyTypes.ts). Project-wide
  // and stored in the database, so re-read after every successful edit — a
  // digit-only key pattern may have declared a key numeric.
  const [keyTypes, setKeyTypes] = useState<SchemaKeyTypesResponse | null>(null)
  const [keyTypeError, setKeyTypeError] = useState('')
  const [keyTypeBusy, setKeyTypeBusy] = useState(false)
  const [pendingConfirm, setPendingConfirm] = useState<{ key: string; text: string } | null>(null)
  const loadKeyTypes = useCallback(() => {
    callBackend('get_schema_key_types', {})
      .then(res => setKeyTypes(res as SchemaKeyTypesResponse))
      .catch(err => setKeyTypeError((err as Error).message || 'Could not read schema key types'))
  }, [])
  useEffect(() => { loadKeyTypes() }, [loadKeyTypes, lastResult])

  const setNumeric = async (key: string, numeric: boolean, confirm = false) => {
    setKeyTypeBusy(true)
    setKeyTypeError('')
    try {
      const res = (await callBackend('set_schema_key_type', {
        key,
        key_type: numeric ? 'numeric' : null,
        confirm_respelling: confirm,
      })) as SetSchemaKeyTypeResult
      if (res.needs_confirm && res.impact) {
        setPendingConfirm({ key, text: impactSummary(res.impact) })
      } else if (!res.ok) {
        setKeyTypeError(res.error || 'The change was refused.')
      } else {
        setPendingConfirm(null)
      }
    } catch (err) {
      setKeyTypeError((err as Error).message || 'Request failed')
    } finally {
      setKeyTypeBusy(false)
      loadKeyTypes()
    }
  }
  const regexDeclared = lastResult?.schema_key_types?.declared ?? []
  const regexHints = lastResult?.schema_key_types?.hints ?? []
  // Declared outside the entities file: every edit control is locked up
  // front rather than taking input the write would refuse.
  const editability = useEntityEditability('path_input', label)
  const locked = isLockedForEditing(editability)
  const inputsDisabled = saving || locked

  // The update rewrites the WHOLE declaration, so every write carries the
  // aliases and key patterns (and each alternate's own) — leaving them out
  // would drop them.
  const write = (
    t: string,
    root: string,
    alts: PathInputAlternate[],
    al: PathInputAliases = aliases,
    kr: PathInputKeyRegex = key_regex,
  ) =>
    submit('update_path_input', {
      name: label,
      template: t,
      root_folder: root.trim() || null,
      alternate_templates: alts.length ? alts : null,
      aliases: al,
      key_regex: kr,
    })

  const templateDirty =
    templateDraft !== template || rootDraft !== (root_folder ?? '')

  const saveTemplate = () => {
    if (!templateDirty) return
    write(templateDraft, rootDraft, alternate_templates)
  }

  const addAlternate = async () => {
    const t = altDraft.trim()
    if (!t) return
    const next = [...alternate_templates, { template: t, root_folder: null }]
    if (await write(template, rootDraft, next)) setAltDraft('')
  }

  const removeAlternate = (index: number) =>
    write(template, rootDraft, alternate_templates.filter((_, i) => i !== index))

  const addAlias = async () => {
    const key = aliasKey || keys[0] || ''
    const canonical = aliasCanonical.trim()
    const spellings = parseSpellings(aliasSpellings)
    if (!key || !canonical || spellings.length === 0) return
    if (await write(template, rootDraft, alternate_templates, withAlias(aliases, key, canonical, spellings))) {
      setAliasCanonical('')
      setAliasSpellings('')
    }
  }

  const removeAlias = (key: string, canonical: string) =>
    write(template, rootDraft, alternate_templates, withoutAlias(aliases, key, canonical))

  // Not trimmed: a pattern's spaces can be meaningful.
  const addPattern = async () => {
    const key = patternKey || keys[0] || ''
    if (!key || !patternDraft) return
    if (await write(template, rootDraft, alternate_templates, aliases, withPattern(key_regex, key, patternDraft))) {
      setPatternDraft('')
    }
  }

  const removePattern = (key: string) =>
    write(template, rootDraft, alternate_templates, aliases, withoutPattern(key_regex, key))

  const [nameDraft, setNameDraft] = useState(label)
  const saveName = async () => {
    const next = nameDraft.trim()
    if (!next || next === label) { setNameDraft(label); return }
    // Success re-keys this node to pathInput__{next}: the refreshed graph
    // no longer holds the selected id, so the panel closes on its own.
    if (await submit('rename_path_input', { name: label, new_name: next })) bumpGraph()
  }

  // Where the declaration lives, named so nobody goes looking for it in
  // scistack.toml (project config, which never holds entities).
  const declaredIn = editability?.file ? formatLocation({ file: editability.file, line: null }) : 'the entities file'

  const keys = parseTemplateKeys(template)

  const handleDeepCopy = useCallback(() => {
    callBackend('deep_copy_path_input', { node_id: id })
      .then(() => { setDeepCopyError(''); bumpGraph() })
      .catch(err => setDeepCopyError((err as Error).message))
  }, [id, bumpGraph])

  return (
    <div style={styles.root}>
      <PanelHeader
        kind="pathInput"
        name={label}
        nameSlot={(
            <input
              style={locked ? { ...styles.name, ...styles.nameLocked } : styles.name}
              value={nameDraft}
              disabled={inputsDisabled}
              aria-label="PathInput name"
              title={locked ? undefined : 'Rename — Enter to save, Escape to cancel'}
              onChange={e => { setNameDraft(e.target.value); clearError() }}
              onBlur={saveName}
              onKeyDown={e => {
                // Enter saves BY blurring, so the save runs once — calling
                // saveName here as well would fire a second rename of the
                // already-renamed old name when the panel unmounts.
                if (e.key === 'Enter') e.currentTarget.blur()
                if (e.key === 'Escape') { setNameDraft(label); clearError() }
              }}
            />
        )}
        source={editability?.file ? { file: editability.file, line: editability.line } : null}
        readOnly={locked && editability?.file ? { file: editability.file, line: editability.line } : null}
      />

      <section style={styles.section}>
        <div style={styles.sectionTitle}>Path Template</div>
        <input
          style={locked ? styles.inputLocked : styles.input}
          value={templateDraft}
          disabled={inputsDisabled}
          placeholder="{subject}/{trial}.csv"
          onChange={e => { setTemplateDraft(e.target.value); clearError() }}
          onBlur={saveTemplate}
          onKeyDown={e => {
            if (e.key === 'Enter') saveTemplate()
            if (e.key === 'Escape') { setTemplateDraft(template); clearError() }
          }}
        />
        {!locked && (
          <div style={styles.hint}>
            Shared by name — saving rewrites this PathInput's entry in{' '}
            <span style={styles.mono}>{declaredIn}</span> (not scistack.toml).
            Replacing the template re-points existing runs at the new one;
            adding an alternate below never does. Renaming keeps its runs.
          </div>
        )}
      </section>

      <section style={styles.section}>
        <div style={styles.sectionTitle}>Root Folder</div>
        <input
          style={locked ? styles.inputLocked : styles.input}
          value={rootDraft}
          disabled={inputsDisabled}
          placeholder="(not set)"
          onChange={e => { setRootDraft(e.target.value); clearError() }}
          onBlur={saveTemplate}
          onKeyDown={e => {
            if (e.key === 'Enter') saveTemplate()
            if (e.key === 'Escape') { setRootDraft(root_folder ?? ''); clearError() }
          }}
        />
      </section>

      <section style={styles.section}>
        <div style={styles.sectionTitle}>Spelling Aliases</div>
        <div style={styles.hint}>
          One value spelled several ways on disk — e.g. a session that is
          "Baseline" in a folder and "BL" in a file name: use{' '}
          <span style={styles.mono}>{'{session}'}</span> in both places and alias
          Baseline to BL. The stored value is the one on the left.
        </div>

        {aliasRows(aliases).length === 0 ? (
          <div style={styles.empty}>No aliases — every value matches only its own spelling.</div>
        ) : (
          aliasRows(aliases).map(row => (
            <div key={`${row.key}:${row.canonical}`} style={styles.altRow}>
              <div style={styles.altTemplateText}>
                <span style={styles.aliasKey}>{row.key}</span>{' '}
                {row.canonical} <span style={styles.aliasArrow}>←</span> {row.spellings.join(', ')}
              </div>
              <button
                style={styles.removeBtn}
                onClick={() => removeAlias(row.key, row.canonical)}
                disabled={inputsDisabled}
                title="Remove this alias"
              >
                ×
              </button>
            </div>
          ))
        )}

        {keys.length === 0 ? (
          <div style={styles.empty}>The template has no {'{placeholders}'} to alias.</div>
        ) : (
          <div style={styles.aliasAddGrid}>
            <select
              style={locked ? styles.inputLocked : styles.input}
              value={aliasKey || keys[0]}
              disabled={inputsDisabled}
              aria-label="Alias placeholder"
              onChange={e => { setAliasKey(e.target.value); clearError() }}
            >
              {keys.map(k => <option key={k} value={k}>{k}</option>)}
            </select>
            <input
              style={locked ? styles.inputLocked : styles.input}
              placeholder="stored value, e.g. BL"
              value={aliasCanonical}
              disabled={inputsDisabled}
              aria-label="Alias stored value"
              onChange={e => { setAliasCanonical(e.target.value); clearError() }}
              onKeyDown={e => { if (e.key === 'Enter') addAlias() }}
            />
            <input
              style={{ ...(locked ? styles.inputLocked : styles.input), gridColumn: '1 / span 2' }}
              placeholder="other spellings, comma-separated, e.g. Baseline"
              value={aliasSpellings}
              disabled={inputsDisabled}
              aria-label="Alias spellings"
              onChange={e => { setAliasSpellings(e.target.value); clearError() }}
              onKeyDown={e => {
                if (e.key === 'Enter') addAlias()
                if (e.key === 'Escape') { setAliasCanonical(''); setAliasSpellings(''); clearError() }
              }}
            />
            <button
              style={locked ? styles.addBtnLocked : styles.addBtn}
              onClick={addAlias}
              disabled={inputsDisabled}
            >
              {saving ? '…' : 'Add'}
            </button>
          </div>
        )}
      </section>

      <section style={styles.section}>
        <div style={styles.sectionTitle}>Key Patterns</div>
        <div style={styles.hint}>
          A regular expression for what a placeholder matches on disk — e.g.{' '}
          <span style={styles.mono}>{'R2_\\d{3}'}</span> for subjects like R2_001
          whose names contain the <span style={styles.mono}>_</span> separator,
          or <span style={styles.mono}>[A-Za-z]+</span> to split{' '}
          <span style={styles.mono}>{'{speed}{trial}'}</span>. An aliased key also
          matches its alias spellings, then stores the value on the left.
        </div>

        {Object.keys(key_regex).length === 0 ? (
          <div style={styles.empty}>No patterns — each placeholder matches any name.</div>
        ) : (
          Object.entries(key_regex).map(([k, p]) => (
            <div key={k} style={styles.altRow}>
              <div style={styles.altTemplateText}>
                <span style={styles.aliasKey}>{k}</span> <span style={styles.aliasArrow}>~</span> {p}
              </div>
              <button
                style={styles.removeBtn}
                onClick={() => removePattern(k)}
                disabled={inputsDisabled}
                title="Remove this pattern"
              >
                ×
              </button>
            </div>
          ))
        )}

        {keys.length > 0 && (
          <div style={styles.aliasAddGrid}>
            <select
              style={locked ? styles.inputLocked : styles.input}
              value={patternKey || keys[0]}
              disabled={inputsDisabled}
              aria-label="Pattern placeholder"
              onChange={e => { setPatternKey(e.target.value); clearError() }}
            >
              {keys.map(k => <option key={k} value={k}>{k}</option>)}
            </select>
            <input
              style={locked ? styles.inputLocked : styles.input}
              placeholder="pattern, e.g. R2_\d{3}"
              value={patternDraft}
              disabled={inputsDisabled}
              aria-label="Pattern"
              onChange={e => { setPatternDraft(e.target.value); clearError() }}
              onKeyDown={e => {
                if (e.key === 'Enter') addPattern()
                if (e.key === 'Escape') { setPatternDraft(''); clearError() }
              }}
            />
            <button
              style={locked ? styles.addBtnLocked : styles.addBtn}
              onClick={addPattern}
              disabled={inputsDisabled}
            >
              {saving ? '…' : 'Set'}
            </button>
          </div>
        )}
      </section>

      <section style={styles.section}>
        <div style={styles.sectionTitle}>Alternate Templates</div>
        <div style={styles.hint}>
          More than one template runs as EachOf(...) — one for_each call per
          alternative, results concatenated.
        </div>

        {alternate_templates.length === 0 ? (
          <div style={styles.empty}>No alternates — single template only.</div>
        ) : (
          alternate_templates.map((alt, i) => (
            <div key={i} style={styles.altRow}>
              <div style={styles.altTemplateText}>{alt.template}</div>
              {alt.root_folder && (
                <div style={styles.altRootText}>root: {alt.root_folder}</div>
              )}
              {aliasCount(alt.aliases) > 0 && (
                <div style={styles.altRootText} title="This alternate's own aliases — edit them in the entities file">
                  ≈{aliasCount(alt.aliases)}
                </div>
              )}
              <button
                style={styles.removeBtn}
                onClick={() => removeAlternate(i)}
                disabled={inputsDisabled}
                title="Remove this alternate"
              >
                ×
              </button>
            </div>
          ))
        )}

        <div style={styles.addRow}>
          <input
            style={locked ? styles.inputLocked : styles.input}
            placeholder="another template…"
            value={altDraft}
            disabled={inputsDisabled}
            onChange={e => { setAltDraft(e.target.value); clearError() }}
            onKeyDown={e => {
              if (e.key === 'Enter') addAlternate()
              if (e.key === 'Escape') { setAltDraft(''); clearError() }
            }}
          />
          <button
            style={locked ? styles.addBtnLocked : styles.addBtn}
            onClick={addAlternate}
            disabled={inputsDisabled}
          >
            {saving ? '…' : 'Add'}
          </button>
        </div>
      </section>

      {error && (
        <div style={styles.errorBox}>
          {error}
          {readOnlyAt && (
            <div style={styles.errorDetail}>
              Declared in <span style={styles.mono}>{formatLocation(readOnlyAt)}</span> —
              edit it there and hit 🔄 Refresh Code.
            </div>
          )}
        </div>
      )}

      <section style={styles.section}>
        <button style={styles.deepCopyBtn} onClick={handleDeepCopy} type="button">
          Deep copy (make this placement independent)
        </button>
        {deepCopyError && <div style={styles.errorText}>{deepCopyError}</div>}
      </section>

      {keys.length > 0 && (
        <section style={styles.section}>
          <div style={styles.sectionTitle}>Schema Keys</div>
          <div style={styles.keysRow}>
            {keys.map(k => {
              const box = numericCheckbox(keyTypes?.keys.find(i => i.key === k), keyTypeBusy)
              return (
                <span key={k} style={styles.keyTypeRow}>
                  <span style={styles.keyPill}>{k}</span>
                  {box.shown && (
                    <label style={styles.numericLabel} title={box.title}>
                      <input
                        type="checkbox"
                        data-testid={`key-numeric-${k}`}
                        checked={box.checked}
                        disabled={box.disabled}
                        onChange={e => setNumeric(k, e.target.checked)}
                      />
                      Numeric
                    </label>
                  )}
                </span>
              )
            })}
          </div>
          {pendingConfirm && (
            <div style={styles.confirmBox}>
              <div>Declare '{pendingConfirm.key}' numeric? {pendingConfirm.text}</div>
              <div style={styles.addRow}>
                <button
                  style={styles.addBtn}
                  disabled={keyTypeBusy}
                  onClick={() => setNumeric(pendingConfirm.key, true, true)}
                >
                  Declare numeric
                </button>
                <button style={styles.cancelBtn} onClick={() => setPendingConfirm(null)}>
                  Cancel
                </button>
              </div>
            </div>
          )}
          {regexDeclared.length > 0 && <div style={styles.noteText}>{declaredNote(regexDeclared)}</div>}
          {regexHints.map(h => (
            <div key={h.key} style={styles.noteText}>{h.reason}</div>
          ))}
          {keyTypeError && <div style={styles.errorText}>{keyTypeError}</div>}
        </section>
      )}
    </div>
  )
}

const styles: Record<string, React.CSSProperties> = {
  input: {
    width: '100%',
    background: '#1a1a2e',
    border: '1px solid #333',
    borderRadius: 3,
    color: '#ccc',
    fontFamily: 'monospace',
    fontSize: 11,
    padding: '3px 6px',
    minWidth: 0,
    boxSizing: 'border-box',
  },
  addRow: {
    display: 'flex',
    gap: 6,
    marginTop: 6,
  },
  addBtn: {
    background: '#d97706',
    border: 'none',
    borderRadius: 3,
    color: '#fff',
    fontSize: 11,
    padding: '3px 8px',
    cursor: 'pointer',
    fontWeight: 600,
  },
  // Greyed, not hidden: the values stay readable, only writing is refused.
  inputLocked: {
    width: '100%',
    background: '#15151f',
    border: '1px solid #2a2a2a',
    borderRadius: 3,
    color: '#777',
    fontFamily: 'monospace',
    fontSize: 11,
    padding: '3px 6px',
    minWidth: 0,
    boxSizing: 'border-box',
    cursor: 'not-allowed',
  },
  addBtnLocked: {
    background: '#3a3a3a',
    border: 'none',
    borderRadius: 3,
    color: '#777',
    fontSize: 11,
    padding: '3px 8px',
    cursor: 'not-allowed',
    fontWeight: 600,
  },
  removeBtn: {
    background: 'transparent',
    border: 'none',
    color: '#666',
    cursor: 'pointer',
    fontSize: 14,
    padding: '0 2px',
    lineHeight: 1,
  },
  errorBox: {
    background: 'rgba(255, 77, 79, 0.12)',
    border: '1px solid #ff4d4f',
    borderRadius: 4,
    padding: '6px 8px',
    fontSize: 11,
    color: '#ff9a9c',
    whiteSpace: 'pre-wrap',
  },
  errorDetail: {
    marginTop: 4,
    color: '#c98a8b',
  },
  root: {
    padding: '12px',
    color: '#ccc',
    fontSize: 12,
  },
  name: {
    fontFamily: 'monospace',
    fontWeight: 700,
    fontSize: 13,
    color: '#fbbf24',
    marginBottom: 12,
    width: '100%',
    boxSizing: 'border-box',
    background: 'transparent',
    border: '1px solid transparent',
    borderBottom: '1px dashed #555',
    padding: '2px 4px',
  },
  nameLocked: {
    borderBottom: '1px solid transparent',
    cursor: 'not-allowed',
  },
  section: {
    marginBottom: 16,
  },
  sectionTitle: {
    fontSize: 10,
    fontWeight: 700,
    color: '#666',
    textTransform: 'uppercase',
    letterSpacing: 0.8,
    marginBottom: 6,
  },
  value: {
    display: 'block',
    width: '100%',
    background: '#1a1a2e',
    border: '1px solid #333',
    borderRadius: 3,
    color: '#e5c8a0',
    fontSize: 11,
    fontFamily: 'monospace',
    padding: '5px 6px',
    boxSizing: 'border-box',
    wordBreak: 'break-all',
  },
  hint: {
    fontSize: 10,
    color: '#666',
    marginTop: 4,
    lineHeight: 1.4,
  },
  mono: {
    fontFamily: 'monospace',
  },
  deepCopyBtn: {
    width: '100%',
    padding: '5px 0',
    background: 'transparent',
    color: '#fbbf24',
    border: '1px solid #92702a',
    borderRadius: 4,
    cursor: 'pointer',
    fontSize: 11,
    fontWeight: 600,
  },
  errorText: {
    marginTop: 6,
    fontSize: 11,
    color: '#f87171',
    whiteSpace: 'pre-wrap',
  },
  keysRow: {
    display: 'flex',
    flexWrap: 'wrap',
    gap: 5,
  },
  keyPill: {
    fontSize: 11,
    fontFamily: 'monospace',
    background: '#3d2e1a',
    border: '1px solid #92702a',
    borderRadius: 3,
    padding: '2px 6px',
    color: '#fbbf24',
  },
  keyTypeRow: {
    display: 'inline-flex',
    alignItems: 'center',
    gap: 4,
  },
  numericLabel: {
    display: 'inline-flex',
    alignItems: 'center',
    gap: 2,
    fontSize: 10,
    color: '#aaa',
    cursor: 'pointer',
  },
  confirmBox: {
    marginTop: 8,
    background: 'rgba(217, 119, 6, 0.12)',
    border: '1px solid #d97706',
    borderRadius: 4,
    padding: '6px 8px',
    fontSize: 11,
    color: '#fcd9a8',
  },
  cancelBtn: {
    background: 'transparent',
    border: '1px solid #555',
    borderRadius: 3,
    color: '#ccc',
    fontSize: 11,
    padding: '3px 8px',
    cursor: 'pointer',
  },
  noteText: {
    marginTop: 6,
    fontSize: 11,
    color: '#9ca3af',
  },
  empty: {
    color: '#555',
    fontStyle: 'italic',
    fontSize: 11,
    marginTop: 6,
  },
  altRow: {
    display: 'flex',
    alignItems: 'center',
    gap: 6,
    marginTop: 6,
    borderBottom: '1px solid #1e1e3a',
    paddingBottom: 4,
  },
  altTemplateText: {
    flex: 1,
    fontFamily: 'monospace',
    fontSize: 11,
    color: '#e5c8a0',
    wordBreak: 'break-all',
  },
  altRootText: {
    fontFamily: 'monospace',
    fontSize: 10,
    color: '#8a7a60',
    wordBreak: 'break-all',
  },
  aliasKey: {
    color: '#fbbf24',
  },
  aliasArrow: {
    color: '#8a7a60',
  },
  aliasAddGrid: {
    display: 'grid',
    gridTemplateColumns: 'minmax(0, 1fr) minmax(0, 1fr) auto',
    gap: 6,
    marginTop: 6,
    alignItems: 'center',
  },
}
