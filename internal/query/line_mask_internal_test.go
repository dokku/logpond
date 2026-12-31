package query

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/promote"
	"github.com/dokku/logpond/internal/storage/duckdb"
)

// #394: a statement with a filter on raw reads its rows from a source
// that has a column for each condition, each once, whichever way the
// clauses were joined, and its arguments are the clause's own.
func TestMaskSource_Columns(t *testing.T) {
	leaf := func(field string, op Op, v any) Leaf {
		return Leaf{Field: field, Op: op, Value: v, CaseSensitive: true}
	}
	compile := func(n Node) Compiled {
		t.Helper()
		c, err := CompileWith(n, promote.Snapshot{}, openLayout)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	a, b := leaf("raw", OpContains, "one"), leaf("raw", OpStartsWith, "two")
	level, service := leaf("level", OpEq, "warn"), leaf("service", OpEq, "api")
	// columns checks that from has one column for each condition of
	// where, one call of the function, and where's arguments.
	columns := func(t *testing.T, where Compiled, conds int, want []any) {
		t.Helper()
		from, args := openLayout.filtered("events", where)
		if len(where.mask) != conds || strings.Count(from, duckdb.MaskFunction+"(") != 1 {
			t.Fatalf("conditions %+v in %s", where.mask, from)
		}
		source, clause, _ := strings.Cut(from, ")) WHERE ")
		for _, m := range where.mask {
			name := quoteIdent(maskPrefix + m.id())
			if strings.Count(source, " AS "+name) != 1 || !strings.Contains(clause, name) {
				t.Errorf("condition %s has not one column that the clause reads: %s", m.key, from)
			}
		}
		// The function is called in the source alone, never in the
		// clause, where DuckDB would copy its arguments.
		if strings.Contains(clause, duckdb.MaskFunction) || strings.Contains(source, "?") {
			t.Errorf("the function or an argument is on the wrong side: %s", from)
		}
		if !reflect.DeepEqual(args, want) || strings.Count(from, "?") != len(args) {
			t.Errorf("arguments %v, want %v, for %d places", args, want, strings.Count(from, "?"))
		}
	}
	t.Run("one clause", func(t *testing.T) {
		columns(t, compile(Group{Op: OpAnd, Children: []Node{a, level, Group{Op: OpOr, Children: []Node{b, service, a}}}}), 2, []any{"warn", "api"})
	})
	t.Run("joined clauses", func(t *testing.T) {
		// A page's bound and an export's positions are joined to the
		// request's clause, and each side may hold conditions on raw.
		bound := Compiled{SQL: `"timestamp" < ?`, Args: []any{7}}
		joined := CombineAnd(compile(Group{Op: OpAnd, Children: []Node{a, level}}), bound, compile(Group{Op: OpOr, Children: []Node{b, a}}))
		columns(t, rowsBetween(3, 9, joined), 2, []any{int64(3), int64(9), "warn", 7})
	})
	t.Run("two filters", func(t *testing.T) {
		// Their statements differ, and so do what tells their rows apart
		// in the match cache.
		one, two := compile(a), compile(leaf("raw", OpContains, "another"))
		if one.SQL == two.SQL {
			t.Errorf("both are %s", one.SQL)
		}
		if whereKey(one) == whereKey(two) || whereKey(one) != whereKey(compile(a)) {
			t.Errorf("keys %q and %q", whereKey(one), whereKey(two))
		}
	})
	t.Run("one name for two contents", func(t *testing.T) {
		// A condition is the same as another by its content, never by
		// its name alone: one column would answer for both.
		one, two := newMaskCond(OpContains, false, []string{"one"}), newMaskCond(OpContains, false, []string{"two"})
		if got := addMask(addMask(nil, one), newMaskCond(OpContains, false, []string{"one"})); len(got) != 1 {
			t.Errorf("the same condition twice: %+v", got)
		}
		if len(one.id()) != 64 || one.id() == two.id() {
			t.Errorf("names %q and %q", one.id(), two.id())
		}
		two.name = one.name
		// The statement fails; nothing panics, and a third is not added.
		got := addMask(addMask([]maskCond{one}, two), two)
		if len(got) != 2 || !got[1].clash {
			t.Fatalf("two contents under one name: %+v", got)
		}
		db, err := duckdb.Open(context.Background(), "", "")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		src := "(SELECT 'm' AS message, '{}' AS rest, 1 AS message_at, 5 AS line_bytes)"
		for _, conds := range [][]maskCond{{one}, got} {
			where := Compiled{SQL: quoteIdent(maskPrefix + one.id()), mask: conds}
			from, args := openLayout.filtered(src, where)
			var n int
			err := db.DB().QueryRowContext(context.Background(), "SELECT count(*) FROM "+from, args...).Scan(&n)
			if clash := len(conds) == 2; clash != (err != nil && strings.Contains(err.Error(), errMaskClash)) {
				t.Errorf("%d conditions: counted %d: %v", len(conds), n, err)
			}
		}
	})
}
