module github.com/open-rails/user-intelligence

go 1.26.6

// The UI package's installed dependencies are not part of the module.
ignore ./sdk/ui/node_modules

require (
	github.com/google/uuid v1.6.0
	github.com/jackc/pgx/v5 v5.11.0
	github.com/open-rails/helpers v1.26.1-0.20261203232530-2fef6f20244e
	github.com/open-rails/migratekit v1.13.0
)

require github.com/stretchr/testify v1.12.1 // indirect

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	golang.org/x/sync v0.23.0 // indirect
	golang.org/x/text v0.42.0 // indirect
)
