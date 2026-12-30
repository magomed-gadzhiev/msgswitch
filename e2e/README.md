# E2E tests (Playwright)

Browser-level acceptance suite for the portal. Layout:

- `tests/` — specs grouped by area (messaging, campaigns, contacts,
  billing, tarification, network statistics, reseller…)
- `pages/` — page objects
- `helpers/` — `api.ts` (portal API calls with the CSRF cookie),
  `test-data.ts` (deliberately invalid phone numbers, so nothing real is
  ever sent)
- `global-setup.ts` — logs in as admin/user/reseller and saves storage
  states (it seeds **no** data; specs create their own entities and assert
  on them)
- `admin-setup.ts` — ensures the admin user from env exists

## Run

```bash
# against the default stack (portal on :8083)
cp .env.e2e.example .env.e2e    # fill credentials
make test-e2e

# against the demo stack (portal on :28083)
BASE_URL=http://localhost:28083 npx playwright test
```

`e2e/.env.e2e` (gitignored) — required keys:

```ini
BASE_URL=http://localhost:28083
TEST_ADMIN_EMAIL=admin@demo.local
TEST_ADMIN_PASSWORD=Admin123!
TEST_USER_EMAIL=client@demo.local
TEST_USER_PASSWORD=Admin123!
TEST_RESELLER_EMAIL=reseller@demo.local
TEST_RESELLER_PASSWORD=Admin123!
```

The demo logins work out of the box against `make demo-up`. Specs create
their own campaigns/contacts/messages, so a seeded demo database is
convenient but not required beyond the accounts.

CI does not run this suite (it needs the full stack); run it locally
against the demo or a dev stack.
