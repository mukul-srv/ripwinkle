// Package vet finds code in workflow functions that can give another result
// when the function runs again.
package vet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const sdk = "github.com/mukul-srv/ripwinkle/sdk"

// Problem is one finding.
type Problem struct {
	Pos     token.Position
	Message string
}

func (p Problem) String() string { return fmt.Sprintf("%s: %s", p.Pos, p.Message) }

// banned functions by their full name, with what to do instead.
var banned = []struct {
	name   *regexp.Regexp
	advice string
}{
	{regexp.MustCompile(`^time\.(Now|Since|Until)$`), "gives another time in a replay: use Context.Now"},
	{regexp.MustCompile(`^time\.(Sleep|After|AfterFunc|Tick|NewTimer|NewTicker)$`), "holds the worker and is lost in a crash: use Context.Sleep"},
	{regexp.MustCompile(`^(math/rand(/v2)?\.([A-MO-Z]\w*|N|NormFloat64)|crypto/rand\.\w+)$`), "gives another value in a replay: use a Step or Context.UUID"},
	{regexp.MustCompile(`^(uuid|github\.com/google/uuid)\.New\w*$`), "gives another value in a replay: use Context.UUID"},
	{regexp.MustCompile(`^\(\*(sync\.WaitGroup|golang\.org/x/sync/errgroup\.Group)\)\.(Go|TryGo)$`), "starts a goroutine, whose order can change: use Parallel"},
	{regexp.MustCompile(`^(os\.(Getenv|LookupEnv|Environ|ExpandEnv|Getwd|Hostname|Getpid|Open\w*|Create\w*|Read\w*|Write\w*|Remove\w*|Rename|Mkdir\w*|Stat|Lstat|Truncate|Chdir)|` +
		`\(\*os\.File\)\.\w+|io/ioutil\.\w+|os/exec\.\w+|\(\*os/exec\.Cmd\)\.\w+|` +
		`net\.(Dial|Listen|Lookup)\w*|\(\*net\.(Dialer|Resolver|ListenConfig)\)\.\w+|` +
		`net/http\.(Get|Head|Post|PostForm)|\(\*net/http\.Client\)\.\w+|` +
		`database/sql\.Open\w*|\(\*database/sql\.(DB|Tx|Conn|Stmt)\)\.\w+|` +
		`\(\*github\.com/jackc/pgx/v5(/pgxpool)?\.(Pool|Conn)\)\.\w+)$`), "reaches outside the workflow: use a Step"},
}

// Check loads the packages that match the patterns, without their tests, and
// checks every function that has a *ripwinkle.Context parameter and what it
// calls in these packages. A function with a context.Context parameter is taken
// for a step.
//
// shortcut: calls through interfaces and function variables, and calls into
// other packages, are not followed; the replay at the end of a run covers them
func Check(ctx context.Context, dir string, patterns ...string) ([]Problem, error) {
	c := &checker{fset: token.NewFileSet(), funcs: map[string]function{}, seen: map[string]bool{}, found: map[Problem]bool{}}
	if err := c.load(ctx, dir, patterns); err != nil {
		return nil, err
	}
	for _, f := range c.funcs {
		if hasParam(f.info.Defs[f.decl.Name].Type(), isContext) {
			c.follow(f)
		}
	}
	for _, p := range c.packages {
		for _, file := range p.files { // literals outside of workflows, as in a call of Register
			ast.Inspect(file, func(n ast.Node) bool {
				if lit, ok := n.(*ast.FuncLit); ok && hasParam(p.info.TypeOf(lit), isContext) {
					c.check(p.info, lit.Body)
				}
				return true
			})
		}
	}
	var problems []Problem
	for p := range c.found {
		problems = append(problems, p)
	}
	slices.SortFunc(problems, func(a, b Problem) int {
		if n := strings.Compare(a.Pos.Filename, b.Pos.Filename); n != 0 {
			return n
		}
		if a.Pos.Offset != b.Pos.Offset {
			return a.Pos.Offset - b.Pos.Offset
		}
		return strings.Compare(a.Message, b.Message)
	})
	return problems, nil
}

type function struct {
	decl *ast.FuncDecl
	info *types.Info
}

type pkg struct {
	files []*ast.File
	info  *types.Info
}

type checker struct {
	fset     *token.FileSet
	packages []pkg
	funcs    map[string]function // by full name
	seen     map[string]bool
	found    map[Problem]bool
}

// load type-checks the packages against the export data that the go command
// builds for their imports.
func (c *checker) load(ctx context.Context, dir string, patterns []string) error {
	cmd := exec.CommandContext(ctx, "go", append([]string{"list", "-export", "-deps", // NOSONAR: runs the go tool of the developer's own PATH
		"-json=ImportPath,Dir,GoFiles,CgoFiles,Export,ImportMap,DepOnly", "--"}, patterns...)...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("go list: %w\n%s", err, bytes.TrimSpace(stderr.Bytes()))
	}
	type listed struct {
		ImportPath, Dir, Export string
		GoFiles, CgoFiles       []string
		ImportMap               map[string]string
		DepOnly                 bool
	}
	var roots []listed
	exports := map[string]string{}
	for d := json.NewDecoder(bytes.NewReader(out)); ; {
		var p listed
		if err := d.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return fmt.Errorf("go list: %w", err)
		}
		exports[p.ImportPath] = p.Export
		if !p.DepOnly && p.ImportPath != sdk { // the SDK makes its own clocks and goroutines safe
			roots = append(roots, p)
		}
	}
	gc := importer.ForCompiler(c.fset, "gc", func(path string) (io.ReadCloser, error) {
		if exports[path] == "" {
			return nil, fmt.Errorf("no export data for %s", path)
		}
		return os.Open(exports[path])
	})
	for _, p := range roots {
		k := pkg{info: &types.Info{Types: map[ast.Expr]types.TypeAndValue{}, Defs: map[*ast.Ident]types.Object{}, Uses: map[*ast.Ident]types.Object{}}}
		for _, name := range slices.Concat(p.GoFiles, p.CgoFiles) {
			file, err := parser.ParseFile(c.fset, filepath.Join(p.Dir, name), nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			k.files = append(k.files, file)
		}
		config := types.Config{FakeImportC: true, Importer: imports(func(path string) (*types.Package, error) {
			if to := p.ImportMap[path]; to != "" {
				path = to
			}
			return gc.Import(path)
		})}
		if _, err := config.Check(p.ImportPath, c.fset, k.files, k.info); err != nil {
			return err
		}
		c.packages = append(c.packages, k)
		for _, file := range k.files {
			for _, d := range file.Decls {
				if d, ok := d.(*ast.FuncDecl); ok && d.Body != nil && d.Name.Name != "_" {
					c.funcs[k.info.Defs[d.Name].(*types.Func).FullName()] = function{d, k.info}
				}
			}
		}
	}
	return nil
}

type imports func(string) (*types.Package, error)

func (f imports) Import(path string) (*types.Package, error) { return f(path) }

func (c *checker) report(n ast.Node, format string, a ...any) {
	c.found[Problem{c.fset.Position(n.Pos()), fmt.Sprintf(format, a...)}] = true
}

func (c *checker) follow(f function) {
	fn := f.info.Defs[f.decl.Name].(*types.Func)
	if name := fn.FullName(); !c.seen[name] {
		c.seen[name] = true
		c.check(f.info, f.decl.Body)
	}
}

// check reports what the body of a workflow function must not do.
func (c *checker) check(info *types.Info, body ast.Node) {
	ast.Inspect(body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncLit:
			return !hasParam(info.TypeOf(n), isGoContext) // the body of a step
		case *ast.GoStmt:
			c.report(n, "a goroutine runs in another order in a replay: use Parallel")
		case *ast.SelectStmt:
			c.report(n, "select can take another case in a replay: use Parallel or WaitSignal")
			return true
		case *ast.SendStmt:
			c.report(n, "a channel does not survive a crash: use WaitSignal")
		case *ast.UnaryExpr:
			if n.Op == token.ARROW {
				c.report(n, "a channel does not survive a crash: use WaitSignal")
			}
		case *ast.RangeStmt:
			switch {
			case isChan(info.TypeOf(n.X)):
				c.report(n, "a channel does not survive a crash: use WaitSignal")
			case unordered(info, n.X) && commands(info, n.Body):
				c.report(n, "a map gives its keys in another order in a replay: sort them before issuing commands")
			}
		case *ast.Ident:
			fn, ok := info.Uses[n].(*types.Func)
			if !ok {
				return true
			}
			fn = fn.Origin()
			name := fn.FullName()
			for _, b := range banned {
				if b.name.MatchString(name) {
					c.report(n, "%s %s", name, b.advice)
				}
			}
			if f, ok := c.funcs[name]; ok && !hasParam(fn.Type(), isGoContext) {
				c.follow(f)
			}
		}
		return true
	})
}

func hasParam(t types.Type, is func(types.Type) bool) bool {
	sig, ok := t.(*types.Signature)
	if !ok {
		return false
	}
	for v := range sig.Params().Variables() {
		if is(v.Type()) {
			return true
		}
	}
	return false
}

func named(t types.Type, path, name string) bool {
	n, ok := types.Unalias(t).(*types.Named)
	return ok && n.Obj().Name() == name && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == path
}

func isContext(t types.Type) bool {
	p, ok := types.Unalias(t).(*types.Pointer)
	return ok && named(p.Elem(), sdk, "Context")
}

func isGoContext(t types.Type) bool { return named(t, "context", "Context") }

func isChan(t types.Type) bool {
	if t == nil {
		return false
	}
	_, ok := t.Underlying().(*types.Chan)
	return ok
}

// unordered reports whether x is a map or an iterator of package maps.
func unordered(info *types.Info, x ast.Expr) bool {
	if t := info.TypeOf(x); t != nil {
		if _, ok := t.Underlying().(*types.Map); ok {
			return true
		}
	}
	call, ok := ast.Unparen(x).(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	fn, ok := info.Uses[sel.Sel].(*types.Func)
	return ok && fn.Pkg() != nil && fn.Pkg().Path() == "maps" && slices.Contains([]string{"All", "Keys", "Values"}, fn.Name())
}

// commands reports whether a block uses the Context or prepares steps.
func commands(info *types.Info, body ast.Node) (yes bool) {
	ast.Inspect(body, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok {
			obj := info.Uses[id]
			if v, ok := obj.(*types.Var); ok && isContext(v.Type()) {
				yes = true
			}
			if fn, ok := obj.(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == sdk && fn.Name() == "Into" {
				yes = true
			}
		}
		return !yes
	})
	return yes
}
