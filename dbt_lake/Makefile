SHELL := /bin/bash

DBT    ?= uv run --group dbt dbt --profiles-dir .
CH_TGT ?= ch_prod

.PHONY: help deps build test docs clean

help: ## list targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-8s\033[0m %s\n", $$1, $$2}'

deps: ## install dbt packages (commit package-lock.yml)
	$(DBT) deps

build: ## build and test silver + gold (the + selects ancestors)
	$(DBT) build --target $(CH_TGT) --select +tag:gold

test: ## run every test
	$(DBT) test --target $(CH_TGT)

docs: ## generate the docs site into target/
	$(DBT) docs generate --target $(CH_TGT)

clean:
	$(DBT) clean
