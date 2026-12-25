package arch_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const modulePath = "github.com/naufalandya/saga-outbox-orchestrator"

// TestArchitectureBoundaries enforces Clean Architecture package dependency
// boundaries across internal/ using Go's AST parser. Core domain packages
// (fencing, outbox, saga) must follow a strict acyclic layering and stay
// isolated from simulation harnesses, CLI entrypoints, and net/http.
func TestArchitectureBoundaries(t *testing.T) {
	rules := map[string][]string{
		"fencing": {
			modulePath + "/cmd/",
			modulePath + "/internal/outbox",
			modulePath + "/internal/saga",
			modulePath + "/internal/sim",
			modulePath + "/internal/chaos",
			modulePath + "/internal/api",
			"net/http",
		},
		"outbox": {
			modulePath + "/cmd/",
			modulePath + "/internal/saga",
			modulePath + "/internal/sim",
			modulePath + "/internal/chaos",
			modulePath + "/internal/api",
			"net/http",
		},
		"saga": {
			modulePath + "/cmd/",
			modulePath + "/internal/sim",
			modulePath + "/internal/chaos",
			modulePath + "/internal/api",
			"net/http",
		},
		"sim": {
			modulePath + "/cmd/",
			modulePath + "/internal/api",
			"net/http",
		},
	}

	for pkg, forbidden := range rules {
		t.Run(pkg, func(t *testing.T) {
			pkgDir := filepath.Join(".", pkg)
			fset := token.NewFileSet()
			checkedFiles := 0

			err := filepath.WalkDir(pkgDir, func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if d.IsDir() {
					return nil
				}
				if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
					return nil
				}

				file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
				if err != nil {
					return err
				}
				checkedFiles++

				for _, imp := range file.Imports {
					impPath, err := strconv.Unquote(imp.Path.Value)
					if err != nil {
						return err
					}
					for _, prefix := range forbidden {
						if matchesForbidden(impPath, prefix) {
							t.Errorf("%s imports forbidden dependency %q (rule %q)", path, impPath, prefix)
						}
					}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("walk package %s: %v", pkg, err)
			}
			if checkedFiles == 0 {
				t.Fatalf("expected non-test .go files in internal/%s, found 0", pkg)
			}
		})
	}
}

func matchesForbidden(importPath, forbidden string) bool {
	if strings.HasSuffix(forbidden, "/") {
		return strings.HasPrefix(importPath, forbidden)
	}
	return importPath == forbidden || strings.HasPrefix(importPath, forbidden+"/")
}
