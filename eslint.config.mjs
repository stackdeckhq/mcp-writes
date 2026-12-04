import eslint from '@eslint/js';
import tseslint from 'typescript-eslint';

// A path inside one person's home folder works on that machine only and puts their
// account name in git history. Use tmpdir() from node:os or repo-relative paths.
const HOME_PATH = String.raw`\x2F(?:Users|home)\x2F[\w.-]+\x2F`;
const HOME_PATH_MESSAGE = 'No home folder paths in code. Use tmpdir() from node:os, or a path relative to the repo.';

export default tseslint.config(
  {
    ignores: [
      'node_modules/**',
      '**/node_modules/**',
      '**/dist/**',
      '**/target/**',
      '**/.venv/**',
    ],
  },
  eslint.configs.recommended,
  {
    files: ['**/*.ts'],
    extends: [...tseslint.configs.strictTypeChecked],
    languageOptions: { parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname } },
    linterOptions: { noInlineConfig: true },
    rules: {
      'max-lines': ['error', { max: 400, skipBlankLines: true, skipComments: true }],
      '@typescript-eslint/consistent-type-imports': 'error',
      '@typescript-eslint/restrict-template-expressions': ['error', { allowNumber: true }],
      'no-restricted-syntax': [
        'error',
        { selector: `Literal[value=/${HOME_PATH}/u]`, message: HOME_PATH_MESSAGE },
        { selector: `TemplateElement[value.raw=/${HOME_PATH}/u]`, message: HOME_PATH_MESSAGE },
      ],
    },
  },
  {
    files: ['packages/mcp-writes/tests/**/*.ts'],
    rules: {
      '@typescript-eslint/no-floating-promises': [
        'error',
        { allowForKnownSafeCalls: [{ from: 'package', package: 'node:test', name: ['test', 'describe', 'it'] }] },
      ],
    },
  },
);
