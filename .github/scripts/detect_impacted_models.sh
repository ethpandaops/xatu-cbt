#!/usr/bin/env bash
#
# Detect which test models are impacted by changes in a PR.
# Outputs "all" (run full suite), "none", "schema" (only check that the
# migrations apply) or a comma-separated list of model names.
#
# Usage:
#   ./scripts/detect_impacted_models.sh --network <network> [--base <base_ref>]
#
# Examples:
#   ./scripts/detect_impacted_models.sh --network mainnet
#   ./scripts/detect_impacted_models.sh --network sepolia --base origin/master
#

set -euo pipefail

NETWORK=""
BASE_REF="origin/master"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --network) NETWORK="$2"; shift 2 ;;
        --base) BASE_REF="$2"; shift 2 ;;
        *) echo "Unknown argument: $1" >&2; exit 1 ;;
    esac
done

if [[ -z "$NETWORK" ]]; then
    echo "Usage: $0 --network <network> [--base <base_ref>]" >&2
    exit 1
fi

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
MODELS_DIR="$REPO_ROOT/models"
TESTS_DIR="$REPO_ROOT/tests/$NETWORK/models"

if ! compgen -G "$TESTS_DIR/*.yaml" > /dev/null; then
    echo "none"
    exit 0
fi

# Get changed files relative to base
# --no-renames lists a renamed file's old path too, so a model or script that
# still refers to it is selected.
# A base that can't be diffed against tests everything.
if ! CHANGED_FILES=$(git -C "$REPO_ROOT" diff --no-renames --name-only "$BASE_REF"...HEAD 2>/dev/null ||
                     git -C "$REPO_ROOT" diff --no-renames --name-only "$BASE_REF" HEAD 2>/dev/null); then
    echo "all"
    exit 0
fi

if [[ -z "$CHANGED_FILES" ]]; then
    echo "none"
    exit 0
fi

# Prints a script under models/scripts and every script that imports it,
# directly or through another script (dim_client_commit.py imports
# dim_client_release.py).
script_and_importers() {
    local -A seen=(["$1"]=1)
    local queue=("$1") script importer
    while [[ ${#queue[@]} -gt 0 ]]; do
        script="${queue[0]}"
        queue=("${queue[@]:1}")
        for importer in $(grep -lE "^[[:space:]]*(from|import)[[:space:]]+${script%.py}([[:space:]]|,|$)" "$MODELS_DIR"/scripts/*.py 2>/dev/null); do
            importer=$(basename "$importer")
            if [[ -z "${seen[$importer]:-}" ]]; then
                seen["$importer"]=1
                queue+=("$importer")
            fi
        done
    done
    printf '%s\n' "${!seen[@]}"
}

# Prints the models whose models.overrides entries differ between the merge
# base and HEAD, or "*" when the change can affect every model: the file can't
# be parsed (the harness then drops all of its overrides), was added or
# removed, changed outside models.overrides, or yq isn't installed.
changed_override_models() {
    local file="$1" merge_base old new
    if ! command -v yq > /dev/null; then
        echo "*"
        return
    fi
    merge_base=$(git -C "$REPO_ROOT" merge-base "$BASE_REF" HEAD 2>/dev/null || echo "$BASE_REF")
    if ! old=$(git -C "$REPO_ROOT" show "$merge_base:$file" 2>/dev/null | yq -o=json '.' 2>/dev/null) ||
       ! new=$(yq -o=json '.' "$REPO_ROOT/$file" 2>/dev/null); then
        echo "*"
        return
    fi
    jq -rn --argjson old "${old:-null}" --argjson new "${new:-null}" '
        if ($old | type) != "object" or ($new | type) != "object"
            or ($old | del(.models.overrides)) != ($new | del(.models.overrides)) then "*"
        else
            [$old.models.overrides // {}, $new.models.overrides // {}]
            | (.[0] + .[1] | keys[]) as $key
            | select(.[0][$key] != .[1][$key])
            | $key | sub("^.*\\."; "")
        end'
}

# Prints an up migration's statements with comments and quoted strings
# removed, on one line: the HEAD version and, for a file that existed there, the
# merge-base version, so an edit that drops or renames a table still counts it.
migration_text() {
    local file="$1" merge_base
    merge_base=$(git -C "$REPO_ROOT" merge-base "$BASE_REF" HEAD 2>/dev/null || echo "$BASE_REF")
    {
        cat "$REPO_ROOT/$file" 2>/dev/null || true
        echo
        git -C "$REPO_ROOT" show "$merge_base:$file" 2>/dev/null || true
    } | perl -0777 -pe "s{'(?:[^'\\\\]|\\\\.|'')*'|--[^\\n]*|/\\*.*?\\*/}{ }gs; s{\\s+}{ }g"
}

# Prints the models a changed up migration affects: models named after a table
# it creates, alters, drops or inserts into (without database qualifier or
# _local suffix), and models whose SQL or script reads that table (helper
# tables such as helper_storage_slot_next_touch_latest_state). Tables nothing
# reads, such as the tables of removed models, affect no test. Prints "*" for
# CBT admin tables, statements that move data or names between tables (RENAME,
# ALTER TABLE ... RENAME TO, EXCHANGE, materialized views, INSERT INTO
# TABLE/FUNCTION), or a migration
# whose tables can't be read.
migration_models() {
    local file="$1" text tables table model_file
    # Deleting rows from the CBT admin tables, done after recreating a model's
    # table, changes nothing in tests, whose admin tables start empty.
    text=$(migration_text "$file" |
        perl -pe 's{\bALTER\s+TABLE\s+[`"]?(\w+[`"]?\.[`"]?)?admin_\w+[`"]?\s+(ON\s+CLUSTER\s+((?!DELETE\b)\S+\s+)?)?DELETE\s+WHERE[^;]*;?}{ }gi')
    if grep -qiP '\b(RENAME\s+(TABLE|DICTIONARY|TO)|EXCHANGE\s+(TABLES|DICTIONARIES)|MATERIALIZED\s+VIEW|INSERT\s+INTO\s+(TABLE|FUNCTION))\b' <<< "$text"; then
        echo "*"
        return
    fi
    tables=$(grep -oiP '\b(TABLE|VIEW|DICTIONARY|INSERT\s+INTO)\s+(IF\s+(NOT\s+)?EXISTS\s+)?[`"]?([A-Za-z0-9_]+[`"]?\.[`"]?)?[A-Za-z0-9_]+' <<< "$text" |
        awk '{print $NF}' | tr -d '`"' | sed 's/^.*\.//; s/_local$//' | sort -u)
    if [[ -z "$tables" ]]; then
        echo "*"
        return
    fi
    for table in $tables; do
        if [[ "$table" == admin_* ]]; then
            echo "*"
            return
        fi
        for model_file in "$MODELS_DIR"/transformations/"$table".* \
                $(grep -lw -- "$table" "$MODELS_DIR"/transformations/* "$MODELS_DIR"/scripts/* 2>/dev/null); do
            [[ -f "$model_file" ]] || continue
            case "$model_file" in
                "$MODELS_DIR"/scripts/*)
                    for script in $(script_and_importers "$(basename "$model_file")"); do
                        grep -lF "/$script" "$MODELS_DIR"/transformations/*.yml 2>/dev/null || true
                    done
                    ;;
                *) echo "$model_file" ;;
            esac
        done
    done | xargs -r -n1 basename | sed 's/\.[^.]*$//' | sort -u
}

# Check for non-model changes that should trigger a full run
HAS_NON_MODEL_CHANGES=false
while IFS= read -r file; do
    case "$file" in
        models/external/*|models/transformations/*) ;; # model files - handled below
        models/scripts/*)                              ;; # script models - handled below
        tests/*)                                       ;; # test files - handled below
        overrides.tests.yaml)                          ;; # test overrides - handled below
        overrides.yaml)                                ;; # production overrides - tests don't read them
        scripts/*)                                     ;; # repo tooling - not used by tests
        migrations/*.sql)                              ;; # migrations - handled below
        pkg/proto/*)                                   ;; # generated proto code for models
        .github/*)                                     ;; # CI files - don't affect models
        *.md)                                          ;; # docs - don't affect models
        go.mod|go.sum|buf.lock)                        ;; # dependency files - don't affect models
        Makefile)                                      ;; # build tooling - don't affect models
        *)
            HAS_NON_MODEL_CHANGES=true
            break
            ;;
    esac
done <<< "$CHANGED_FILES"

if [[ "$HAS_NON_MODEL_CHANGES" == "true" ]]; then
    echo "all"
    exit 0
fi

# Collect directly changed model names
declare -A CHANGED_MODELS
CHANGED_MODELS_COUNT=0
MIGRATIONS_CHANGED=false

# Prints "none", or "schema" when an up migration changed: no tested model
# reads its tables, but the workflow still checks that the migrations apply.
nothing_to_test() {
    if [[ "$MIGRATIONS_CHANGED" == "true" ]]; then
        echo "schema"
    else
        echo "none"
    fi
}

while IFS= read -r file; do
    case "$file" in
        models/external/*)
            model=$(basename "$file" | sed 's/\.[^.]*$//')
            CHANGED_MODELS["$model"]=1
            CHANGED_MODELS_COUNT=$((CHANGED_MODELS_COUNT + 1))
            ;;
        models/transformations/*)
            model=$(basename "$file" | sed 's/\.[^.]*$//')
            CHANGED_MODELS["$model"]=1
            CHANGED_MODELS_COUNT=$((CHANGED_MODELS_COUNT + 1))
            ;;
        tests/*/models/*)
            model=$(basename "$file" | sed 's/\.[^.]*$//')
            CHANGED_MODELS["$model"]=1
            CHANGED_MODELS_COUNT=$((CHANGED_MODELS_COUNT + 1))
            ;;
        tests/*/datasets/*)
            # Shared datasets: the tests that name them.
            [[ "$(dirname "$(dirname "$file")")" == "tests/$NETWORK" ]] || continue
            dataset=$(basename "$file" | sed 's/\.[^.]*$//')
            for test_file in $(grep -lE "^dataset:[[:space:]]*['\"]?${dataset}['\"]?[[:space:]]*(#.*)?$" "$TESTS_DIR"/*.yaml 2>/dev/null); do
                model=$(basename "$test_file" .yaml)
                CHANGED_MODELS["$model"]=1
                CHANGED_MODELS_COUNT=$((CHANGED_MODELS_COUNT + 1))
            done
            ;;
        tests/*/snapshots.yaml)
            # Snapshots replace transformations in other tests: every model the file
            # names at HEAD or at the merge base, and so the tests that depend on it.
            [[ "$(dirname "$file")" == "tests/$NETWORK" ]] || continue
            merge_base=$(git -C "$REPO_ROOT" merge-base "$BASE_REF" HEAD 2>/dev/null || echo "$BASE_REF")
            for model in $({ cat "$REPO_ROOT/$file" 2>/dev/null || true; echo; git -C "$REPO_ROOT" show "$merge_base:$file" 2>/dev/null || true; } |
                    grep -oE '^[[:space:]]+[A-Za-z0-9_]+:[[:space:]]*(#.*)?$' | sed -E 's/^[[:space:]]+//; s/:.*//' | sort -u); do
                CHANGED_MODELS["$model"]=1
                CHANGED_MODELS_COUNT=$((CHANGED_MODELS_COUNT + 1))
            done
            ;;
        models/scripts/*)
            # Script models run their script through `exec:` in a transformation yml.
            # A script no model runs (a helper, or a rename the yml doesn't follow
            # yet) could affect anything.
            script_models=0
            for script in $(script_and_importers "$(basename "$file")"); do
                for model_file in $(grep -lF "/$script" "$MODELS_DIR"/transformations/*.yml 2>/dev/null); do
                    model=$(basename "$model_file" | sed 's/\.[^.]*$//')
                    CHANGED_MODELS["$model"]=1
                    CHANGED_MODELS_COUNT=$((CHANGED_MODELS_COUNT + 1))
                    script_models=$((script_models + 1))
                done
            done
            if [[ "$script_models" -eq 0 ]]; then
                echo "all"
                exit 0
            fi
            ;;
        migrations/*.up.sql)
            # Tests build their schema from the up migrations; down migrations never run.
            MIGRATIONS_CHANGED=true
            migrated_models=$(migration_models "$file")
            if [[ "$migrated_models" == *"*"* ]]; then
                echo "all"
                exit 0
            fi
            for model in $migrated_models; do
                CHANGED_MODELS["$model"]=1
                CHANGED_MODELS_COUNT=$((CHANGED_MODELS_COUNT + 1))
            done
            ;;
        overrides.tests.yaml)
            # Only the models whose override entries changed.
            override_models=$(changed_override_models "$file")
            if [[ "$override_models" == *"*"* ]]; then
                echo "all"
                exit 0
            fi
            for model in $override_models; do
                CHANGED_MODELS["$model"]=1
                CHANGED_MODELS_COUNT=$((CHANGED_MODELS_COUNT + 1))
            done
            ;;
    esac
done <<< "$CHANGED_FILES"

if [[ "$CHANGED_MODELS_COUNT" -eq 0 ]]; then
    nothing_to_test
    exit 0
fi

# Build reverse dependency graph: for each model, find all models that depend on it
# Parse dependencies from transformation model frontmatter
declare -A REVERSE_DEPS

for model_file in "$MODELS_DIR"/transformations/*.sql "$MODELS_DIR"/transformations/*.yml; do
    [[ -f "$model_file" ]] || continue
    model_name=$(basename "$model_file" | sed 's/\.[^.]*$//')

    # Extract dependencies from YAML frontmatter (between --- markers for .sql, or directly for .yml)
    in_frontmatter=false
    in_deps=false
    while IFS= read -r line; do
        if [[ "$line" == "---" ]]; then
            if [[ "$in_frontmatter" == "true" ]]; then
                break # end of frontmatter
            fi
            in_frontmatter=true
            continue
        fi

        # For .yml files, no --- delimiters needed
        if [[ "$model_file" == *.yml ]]; then
            in_frontmatter=true
        fi

        if [[ "$line" =~ ^dependencies: ]]; then
            in_deps=true
            continue
        fi

        if [[ "$in_deps" == "true" ]]; then
            # Check if line is a dependency entry (starts with -)
            if [[ "$line" =~ ^[[:space:]]*-[[:space:]] ]]; then
                # Extract the table name from patterns like:
                # - "{{external}}.canonical_beacon_block"
                # - "{{transformation}}.int_block_canonical"
                dep_name=$(echo "$line" | sed -E 's/.*\{\{(external|transformation)\}\}\.([a-zA-Z0-9_]+).*/\2/')
                if [[ -n "$dep_name" && "$dep_name" != "$line" ]]; then
                    # Add to reverse deps: dep_name -> model_name depends on it
                    if [[ -n "${REVERSE_DEPS[$dep_name]:-}" ]]; then
                        REVERSE_DEPS["$dep_name"]="${REVERSE_DEPS[$dep_name]} $model_name"
                    else
                        REVERSE_DEPS["$dep_name"]="$model_name"
                    fi
                fi
            else
                in_deps=false
            fi
        fi
    done < "$model_file"
done

# A test's extra_models run with its model, so a change to one impacts the test.
for test_file in "$TESTS_DIR"/*.yaml; do
    test_model=$(basename "$test_file" .yaml)
    for extra in $(awk '
        /^extra_models:/ { sub(/^extra_models:[[:space:]]*/, ""); gsub(/[][,"\047]/, " "); print; in_list = 1; next }
        in_list && /^[[:space:]]*-[[:space:]]/ { sub(/^[[:space:]]*-[[:space:]]*/, ""); gsub(/["\047]/, ""); print; next }
        { in_list = 0 }
    ' "$test_file"); do
        REVERSE_DEPS["$extra"]="${REVERSE_DEPS[$extra]:-} $test_model"
    done
done

# BFS to find all downstream impacted models
declare -A IMPACTED
queue=()
for model in "${!CHANGED_MODELS[@]}"; do
    IMPACTED["$model"]=1
    queue+=("$model")
done

while [[ ${#queue[@]} -gt 0 ]]; do
    current="${queue[0]}"
    queue=("${queue[@]:1}")

    if [[ -n "${REVERSE_DEPS[$current]:-}" ]]; then
        for dependent in ${REVERSE_DEPS[$current]}; do
            if [[ -z "${IMPACTED[$dependent]:-}" ]]; then
                IMPACTED["$dependent"]=1
                queue+=("$dependent")
            fi
        done
    fi
done

# Filter to only models that have test files in the target network
TESTABLE=()
for model in "${!IMPACTED[@]}"; do
    if [[ -f "$TESTS_DIR/$model.yaml" ]]; then
        TESTABLE+=("$model")
    fi
done

if [[ ${#TESTABLE[@]} -eq 0 ]]; then
    nothing_to_test
    exit 0
fi

# A list runs in order and its 30m budget, so a large one bunches heavy tests and runs out of time.
# Past half the network's tests, run the full suite instead.
TEST_COUNT=$(find "$TESTS_DIR" -name '*.yaml' | wc -l)
if [[ $(( ${#TESTABLE[@]} * 2 )) -ge "$TEST_COUNT" ]]; then
    echo "all"
    exit 0
fi

# Sort for deterministic output
IFS=$'\n' SORTED=($(sort <<< "${TESTABLE[*]}")); unset IFS

# Join with commas
RESULT=$(IFS=,; echo "${SORTED[*]}")
echo "$RESULT"
