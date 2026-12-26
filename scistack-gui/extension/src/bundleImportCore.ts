/**
 * The vscode-free half of "SciStack: New Project from Bundle…"
 * (.claude/plan-portability.md Stage 8): building the
 * `python -m scistack_gui.bundle_cli` command line, reading its one-line
 * JSON answer, and rendering the import report. The dialogs and the process
 * spawn live in bundleImport.ts.
 *
 * Every decision about the import itself is Python's: this only collects
 * the user's answers and passes them as the CLI's flags, so the terminal
 * (`scistack import`) and this command run one implementation.
 */

import { schemaArg } from './schemaKeysText';

/** What the dialogs collected; each maps onto one CLI flag. */
export interface ImportChoices {
  bundle: string;
  into: string;
  /** Recipient schema keys (a plain list, or one list per branch);
   *  undefined = keep the exporter's, tree included. */
  schema?: string[] | string[][];
  /** Exporter key -> recipient key, or null to drop it. */
  keyMap?: Record<string, string | null>;
  /** PathInput name -> the recipient's folder. */
  pathRoots?: Record<string, string>;
  importHistory: boolean;
  /**
   * Apply the exporter's rules naming specific values (marks, exclusions,
   * declared key values). False: this project runs on other data.
   * Undefined: the CLI's default.
   */
  valueRules?: boolean;
}

function isBranched(schema: string[] | string[][]): schema is string[][] {
  return schema.length > 0 && Array.isArray(schema[0]);
}

/** `bundle-info --json`'s `info` (scidb.project.bundle.preview). */
/** A data folder to ask for: `was` the exporter's folder (when the bundle says),
 *  `here` the folder this computer already has under the same name. */
export interface DataFolderRoot {
  name: string;
  path_inputs: string[];
  templates: string[];
  was: string | null;
  here: string | null;
}

export function dataFolderHint(root: DataFolderRoot): string {
  const parts = [`Used by ${root.path_inputs.join(', ')}; the files are not in the bundle.`];
  if (root.was) parts.push(`The exporter's folder: ${root.was}.`);
  if (root.here) parts.push(`Already set here: ${root.here}.`);
  return parts.join(' ');
}

export interface BundleInfo {
  path: string;
  package: string | null;
  schema_keys: string[];
  /** The exporter's schema as one list per branch (absent in older output). */
  schema_branches?: string[][];
  database: string | null;
  options: Record<string, boolean>;
  sections: Record<string, { files: number; bytes: number }>;
  has_history: boolean;
  has_data: boolean;
  /** Rules naming the exporter's values, per table; null for an older bundle. */
  value_rule_rows?: Record<string, number> | null;
  path_inputs: { name: string; templates: string[]; root_folders: string[] }[];
  /** The data folders outside the project, each once. */
  roots: DataFolderRoot[];
  environment: {
    python: { exported: string | null; here: string };
    missing: string[];
    different: { name: string; exported: string; here: string }[];
    install: string | null;
  } | null;
}

/** `import --json`'s `report` (scidb.project.bundle.ImportReport.to_dict). */
export interface ImportReport {
  root: string;
  db_path: string;
  package: string;
  schema_keys: string[];
  created: string[];
  sections: Record<string, Record<string, unknown>>;
  warnings: string[];
}

export const BUNDLE_CLI_MODULE = 'scistack_gui.bundle_cli';

/** The project bundle's extension. Owned by scidb.project.bundle.EXTENSION;
 *  a pytest (test_bundle_cli.py) fails if this copy drifts from it. */
export const PROJECT_BUNDLE_EXTENSION = '.sciproject';

export function buildInfoArgs(bundle: string): string[] {
  return ['-m', BUNDLE_CLI_MODULE, 'bundle-info', bundle, '--json'];
}

export function buildImportArgs(c: ImportChoices): string[] {
  const args = ['-m', BUNDLE_CLI_MODULE, 'import', c.bundle, '--into', c.into, '--json'];
  if (c.schema && c.schema.length > 0) {
    // Branches travel as ONE text word ("a,b;a,c"), which the CLI splits with
    // scifor.parse_schema_text; a plain list stays one word per key.
    if (isBranched(c.schema)) args.push('--schema', schemaArg(c.schema));
    else args.push('--schema', ...c.schema);
  }
  for (const [from, to] of Object.entries(c.keyMap ?? {})) {
    args.push('--map', `${from}=${to ?? ''}`);
  }
  for (const [name, folder] of Object.entries(c.pathRoots ?? {})) {
    args.push('--path-root', `${name}=${folder}`);
  }
  args.push(c.importHistory ? '--history' : '--no-history');
  if (c.valueRules !== undefined) args.push(c.valueRules ? '--value-rules' : '--no-value-rules');
  return args;
}

/**
 * The CLI prints its answer as the LAST line of stdout (bundle_cli's
 * contract); anything before it is stray output from imported libraries.
 */
export function parseCliJson<T>(stdout: string): { ok: true } & T | { ok: false; error: string } {
  const lines = stdout.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  for (let i = lines.length - 1; i >= 0; i--) {
    if (!lines[i].startsWith('{')) continue;
    try {
      return JSON.parse(lines[i]);
    } catch {
      break;
    }
  }
  return { ok: false, error: `no JSON answer from ${BUNDLE_CLI_MODULE}; output was:\n${stdout.slice(-2000)}` };
}

/**
 * Whether to ask "same data or other data?": only when the history (which
 * carries the rules) is imported, the schema is kept (into another schema no
 * rule applies anyway) and the bundle has rules naming values. An older
 * bundle did not count them (null), so it is asked.
 */
export function asksAboutValueRules(info: BundleInfo, importHistory: boolean, schema: string[]): boolean {
  if (!importHistory || !info.has_history) return false;
  if (schema.join('\u0000') !== info.schema_keys.join('\u0000')) return false;
  const rows = info.value_rule_rows;
  if (rows === undefined || rows === null) return true;
  return Object.values(rows).some((n) => n > 0);
}

/** Exporter keys the recipient schema does not have: each needs a choice. */
export function keysNeedingAChoice(exporter: string[], recipient: string[]): string[] {
  return exporter.filter((k) => !recipient.includes(k));
}

/** The report view: a Markdown document. */
export function formatImportReport(r: ImportReport): string {
  const out: string[] = [];
  out.push(`# Imported \`${r.package}\``, '');
  out.push(`- Project folder: \`${r.root}\``);
  out.push(`- Database: \`${r.db_path}\``);
  out.push(`- Schema: ${r.schema_keys.map((k) => `\`${k}\``).join(' → ')}`, '');

  const schema = (r.sections.schema ?? {}) as {
    key_map?: Record<string, string | null>;
    dropped?: [string, string][];
    flagged?: [string, string][];
  };
  const renamed = Object.entries(schema.key_map ?? {}).filter(([a, b]) => a !== b);
  if (renamed.length > 0) {
    out.push('## Schema keys', '');
    for (const [a, b] of renamed) out.push(`- \`${a}\` → ${b === null ? '_dropped_' : `\`${b}\``}`);
    out.push('');
  }
  if ((schema.dropped ?? []).length + (schema.flagged ?? []).length > 0) {
    out.push('## Review', '');
    for (const [where, key] of schema.dropped ?? []) {
      out.push(`- **dropped** ${where}: referred to \`${key}\`, which has no counterpart`);
    }
    for (const [where, why] of schema.flagged ?? []) out.push(`- ${where}: ${why}`);
    out.push('');
  }

  const env = r.sections.env as BundleInfo['environment'] | undefined;
  if (env && env.install) {
    out.push('## Environment', '');
    if (env.missing.length > 0) out.push(`- Missing: ${env.missing.join(', ')}`);
    for (const d of env.different) out.push(`- ${d.name}: exported ${d.exported}, here ${d.here}`);
    out.push('', 'Install with:', '', '```', env.install, '```', '');
  }

  // kept_at: scidb.project.bundle._import_history_and_data (folder owner: scidb.project.imported).
  const history = r.sections.history as { live?: boolean; kept_at?: string | null } | undefined;
  if (history) {
    out.push('## History', '');
    if (history.live) out.push('- Loaded live, with its data.');
    else if (history.kept_at) {
      out.push(
        `- Run history kept as files in \`${history.kept_at}\` (not in the live database: its data was not in`
        + ' the bundle, or the schema changed). Kept for reproduction checks.',
      );
    } else out.push('- Not imported.');
    out.push('');
  }

  out.push('## Sections', '');
  for (const [name, section] of Object.entries(r.sections).sort()) {
    if (name === 'schema' || name === 'env') continue;
    const parts = Object.entries(section ?? {}).map(([k, v]) =>
      Array.isArray(v) || (v && typeof v === 'object')
        ? `${k}: ${Array.isArray(v) ? v.length : Object.keys(v as object).length}`
        : `${k}: ${String(v)}`,
    );
    out.push(`- **${name}** ${parts.join(', ') || '_nothing to report_'}`);
  }
  out.push('');

  if (r.warnings.length > 0) {
    out.push('## Warnings', '');
    for (const w of r.warnings) out.push(`- ${w}`);
    out.push('');
  }
  out.push(`## Created (${r.created.length})`, '');
  for (const c of r.created) out.push(`- \`${c}\``);
  out.push('');
  return out.join('\n');
}

/** `install --json`'s `install` (scidb.project.environment.InstallReport.to_dict). */
export interface InstallResult {
  status: 'installed' | 'nothing' | 'stopped' | 'failed' | 'skipped';
  requirements: string[];
  installed: string[];
  conflicts: string[];
  reason: string;
  command: string;
}

export function buildInstallArgs(root: string): string[] {
  return ['-m', BUNDLE_CLI_MODULE, 'install', root, '--yes', '--json'];
}

/** One line for a notification; the full detail is in the output channel. */
export function describeInstall(r: InstallResult): string {
  if (r.status === 'installed') return `installed ${r.installed.join(', ')}`;
  if (r.status === 'nothing') return 'nothing to install';
  const conflicts = r.conflicts.length ? ` Conflicts: ${r.conflicts.join('; ')}.` : '';
  const manual = r.command ? ` To install by hand: ${r.command}` : '';
  return `install ${r.status}: ${r.reason}.${conflicts}${manual}`;
}
