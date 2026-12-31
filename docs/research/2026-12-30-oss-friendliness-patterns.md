# Research notes: OSS-friendliness patterns from primary sources

Date: 2026-12-30. Background for the OSS-friendliness waves (README/demo
stack rework, docs structure, community files). Every claim was verified
against the cited primary source during the session; a Not-verified list is
at the end.

## A. GitHub's definition of a healthy repository

- The community profile checks README, LICENSE, CODE_OF_CONDUCT,
  CONTRIBUTING, issue templates and a security policy, with an "Add" button
  per missing item — <https://docs.github.com/en/communities/setting-up-your-project-for-healthy-contributions/about-community-profiles-for-public-repositories>
- Health files are looked up in `.github/`, then root, then `docs/`;
  account-level defaults live in a public `.github` repo (licenses are not
  supported there) — <https://docs.github.com/en/communities/setting-up-your-project-for-healthy-contributions/creating-a-default-community-health-file>
- Issue **forms** (`.yml`) need `name`, `description`, `body`; element types
  `markdown/input/textarea/dropdown/checkboxes/upload`; `validations.required`
  blocks submission; `config.yml` supports `blank_issues_enabled` and
  `contact_links` — <https://docs.github.com/en/communities/using-templates-to-encourage-useful-issues-and-pull-requests/syntax-for-issue-forms>
- PR templates: root / `docs/` / `.github/pull_request_template.md`; apply
  only when merged to the default branch — <https://docs.github.com/en/communities/using-templates-to-encourage-useful-issues-and-pull-requests/creating-a-pull-request-template-for-your-repository>
- README tells "why your project is useful, what they can do with your
  project, and how they can use it"; use relative links — <https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/about-readmes>
- Topics: lowercase/hyphens, ≤50 chars, ≤20 — drive `github.com/topics/`
  discovery — <https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/classifying-your-repository-with-topics>
- Private vulnerability reporting gives researchers a structured channel
  (customize via `.github/VULNERABILITY_REPORT.yml`) — <https://docs.github.com/en/code-security/security-advisories/repository-security-advisories/configuring-private-vulnerability-reporting-for-a-repository>
- SECURITY.md should include a supported-versions table — <https://docs.github.com/en/code-security/getting-started/adding-a-security-policy-to-your-repository>
- Discussions are for transparent conversations that don't need tracking;
  convert to issues when scoped — <https://docs.github.com/en/discussions/quickstart>
- `.github/release.yml` configures auto-generated release notes (categories
  by labels; `labels: '*'` for a catch-all) — <https://docs.github.com/en/repositories/releasing-projects-on-github/automatically-generated-release-notes>
- `good first issue` / `help wanted` feed the repo's `/contribute` page and
  topic pages — <https://docs.github.com/en/issues/using-labels-and-milestones-to-track-work/managing-labels>
- Open Source Guides: link CONTRIBUTING and CODE_OF_CONDUCT from the README;
  put files in the repo root; reviews within 48h correlate with retention;
  "document reality, not aspirations" — <https://opensource.guide/starting-a-project/>, <https://opensource.guide/building-community/>, <https://opensource.guide/best-practices/>

## B. Diátaxis

Four modes on two axes (action/cognition × study/work): tutorials
(learning-oriented), how-to guides (goal-oriented), reference
(information-oriented), explanation (understanding-oriented) —
<https://diataxis.fr/start-here/>. "Crossing or blurring the boundaries … is
at the heart of a vast number of problems in documentation"; improve
incrementally ("decide on one thing you could do right now"). Our `docs/`
layout (getting-started / how-to / reference / explanation) follows this.

## C. First-run demo patterns in self-hosted products

| Product | Pattern | Source |
|---|---|---|
| Keycloak | dev mode (`start-dev`) with explicit "strictly avoided in production"; `--import-realm` is idempotent ("If a realm already exists … the import operation is skipped") | <https://www.keycloak.org/getting-started/getting-started-docker>, <https://www.keycloak.org/server/containers>, <https://www.keycloak.org/server/importExport> |
| Grafana | default admin/admin with forced first-login password change | <https://grafana.com/docs/grafana/latest/setup-grafana/sign-in-to-grafana/> |
| Odoo | demo data is a database-creation choice (`--with-demo`); "never access demo data outside of the demo data declaration" | <https://www.odoo.com/documentation/20.0/developer/tutorials/define_module_data.html> |
| Superset | quickstart ships examples and self-labels non-production | <https://superset.apache.org/docs/quickstart/> |
| Metabase | bundled Sample Database + wizard-created admin (no default password) | <https://www.metabase.com/docs/latest/configuring-metabase/setting-up-metabase> |
| Directus | bootstrap-only env credentials (`ADMIN_EMAIL`/`ADMIN_PASSWORD` apply at first bootstrap) | <https://github.com/directus/docs/blob/main/content/configuration/1.general.md> |
| Chatwoot | one explicit idempotent prepare command (`db:chatwoot_prepare`), re-run after upgrades | <https://developers.chatwoot.com/self-hosted/deployment/docker> |
| Cal.com | dev-only seeded dataset with printed credentials (`yarn dx`) | <https://github.com/calcom/cal.com> |

Cross-cutting: isolation is either a separate database/realm (Odoo,
Keycloak) or bundled-additive (Metabase); reset is done by discarding the
environment (drop the compose project), not in-place demo removal.

## D. Docker / release mechanics

- Compose **profiles**: unprofiled services are "always enabled"; "the core
  services of your application shouldn't be assigned profiles"; activate
  with `--profile` or `COMPOSE_PROFILES` — <https://docs.docker.com/compose/how-tos/profiles/>
- Readiness: `depends_on` long syntax with `service_healthy` /
  `service_completed_successfully` (one-shot init containers);
  `up --wait` exits when healthy; `--exit-code-from` propagates failures —
  <https://docs.docker.com/compose/how-tos/startup-order/>, <https://docs.docker.com/reference/cli/docker/compose/up/>
- Interpolation/precedence: shell > `--env-file` > project `.env`;
  container env: `run -e` > `environment` > `env_file` > image ENV —
  <https://docs.docker.com/compose/how-tos/environment-variables/variable-interpolation/>
- Project names isolate containers/networks/volumes (`-p`,
  `COMPOSE_PROJECT_NAME`) — <https://docs.docker.com/compose/how-tos/project-name/>
- GHCR: images at `ghcr.io/OWNER/NAME`; first publish is **private**;
  `GITHUB_TOKEN` with `packages: write` links the package to the repo —
  <https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry>, <https://github.com/docker/login-action>, <https://github.com/docker/build-push-action>
- golang-migrate `force V` = "Set version V but don't run migration (ignores
  dirty state)" — a dirty-state repair tool, never a routine step —
  <https://github.com/golang-migrate/migrate/tree/master/cmd/migrate>

## E. Contributor conventions

- Conventional Commits grammar; only `feat` (MINOR) and `fix` (PATCH) are
  mandated; breaking via `!`/footer — <https://www.conventionalcommits.org/en/v1.0.0/>
- Dev containers: `devcontainer.json` with `dockerComposeFile`, `features`
  (Go/Node), `postCreateCommand` — <https://containers.dev/implementors/json_reference/>, <https://docs.github.com/en/codespaces/setting-up-your-project-for-codespaces/adding-a-dev-container-configuration/introduction-to-dev-containers>
- Semantic PR titles: the original app is unmaintained; successor is
  `amannn/action-semantic-pull-request` — <https://github.com/probot/semantic-pull-requests>
- All Contributors bot: comment-driven README table —
  <https://github.com/all-contributors/all-contributors/blob/main/src/content/docs/en/app/guides/usage.mdx>
  (source of the allcontributors.org page, whose site redirect-loops)
- CODEOWNERS lookup order `.github/` → root → `docs/`; last matching
  pattern wins — <https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/about-code-owners>

## F. Static docs generators (portability of today's Markdown)

| | Flavor | Notes | Source |
|---|---|---|---|
| Docusaurus | MDX by default | raw `<`/`{` in `.md` can break; relative `.md` links survive versioning | <https://docusaurus.io/docs/markdown-features> |
| MkDocs Material | Python-Markdown | built-in client-side search; Mermaid via superfences | <https://squidfunk.github.io/mkdocs-material/conventions/>, <https://squidfunk.github.io/mkdocs-material/plugins/search/> |
| Astro Starlight | Markdown + MDX/Markdoc | Pagefind search built in | <https://starlight.astro.build/guides/authoring-content/> |

Portability rules applied in this repo: plain CommonMark/GFM bodies, YAML
frontmatter only for metadata, relative `.md` links, Mermaid in fenced
blocks. GitHub Pages "deploy from branch" uses Jekyll by default
(`jekyll-optional-front-matter` enabled by default, so plain Markdown
renders); `nav_order` belongs to the Just the Docs theme, not GitHub —
<https://docs.github.com/en/pages/getting-started-with-github-pages/configuring-a-publishing-source-for-your-github-pages-site>, <https://docs.github.com/en/pages/setting-up-a-github-pages-site-with-jekyll/about-github-pages-and-jekyll>, <https://just-the-docs.github.io/just-the-docs/docs/navigation/>

## Not verified during the session

- Diátaxis's canonical quickstart classification (`diataxis.fr/quickstart/`
  404s; the well-known "quickstart is a tutorial" guidance was not found on
  a live page).
- `superset load_examples` CLI and `SUPERSET_LOAD_EXAMPLES` env var (docs
  pages fetched didn't render them).
- `docker/metadata-action` semver tag patterns (referenced docs not
  fetched).
- MkDocs Material content i18n and Starlight Mermaid doc pages (404 at
  fetch time).
