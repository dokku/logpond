package fieldpath

import "testing"

func TestPathEqual(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{`a.b`, `"a".b`, true},
		{`a.b`, `a."b"`, true},
		{`a.b`, `a.c`, false},
		{`a.b`, `a`, false},
		{`items.0`, `items."0"`, false},
		{`items.0`, `items.0`, true},
		{`items."0"`, `items."0"`, true},
		{`x.+1`, `x."+1"`, false},
		{`labels.""`, `labels.""`, true},
		{`a[0]`, `"a[0]"`, true},
		{`label."com.dokku.app-name"`, `label."com.dokku.app-name"`, true},
	}
	for _, c := range cases {
		pa, err := Parse(c.a)
		if err != nil {
			t.Fatalf("Parse(%q): %v", c.a, err)
		}
		pb, err := Parse(c.b)
		if err != nil {
			t.Fatalf("Parse(%q): %v", c.b, err)
		}
		if got := pa.Equal(pb); got != c.want {
			t.Errorf("%q equal %q = %v, want %v", c.a, c.b, got, c.want)
		}
		if got := pb.Equal(pa); got != c.want {
			t.Errorf("%q equal %q = %v, want %v", c.b, c.a, got, c.want)
		}
	}
}

func TestWrite(t *testing.T) {
	k := func(s string) Step { return Step{Key: s} }
	ix := func(i int) Step { return Step{Index: i, IsIndex: true} }
	cases := []struct {
		steps []Step
		want  string
	}{
		{nil, ""},
		{[]Step{k("service")}, `service`},
		{[]Step{k("label"), k("com.dokku.app-name")}, `label."com.dokku.app-name"`},
		{[]Step{k("items"), ix(0), k("id")}, `items.0.id`},
		{[]Step{k("m"), k("0")}, `m."0"`},
		{[]Step{k("m"), k("+1")}, `m."+1"`},
		{[]Step{k("m"), k("-0")}, `m."-0"`},
		{[]Step{k("")}, `""`},
		{[]Step{k(`a"b`)}, `"a\"b"`},
		{[]Step{k(`a\b`)}, `"a\\b"`},
		{[]Step{k(`"q`)}, `"\"q"`},
		{[]Step{k("app.kubernetes.io/name")}, `"app.kubernetes.io/name"`},
	}
	for _, c := range cases {
		got := Write(c.steps)
		if got != c.want {
			t.Errorf("Write(%v) = %s, want %s", c.steps, got, c.want)
			continue
		}
		if got == "" {
			continue
		}
		p, err := Parse(got)
		if err != nil {
			t.Errorf("Parse(Write) %s: %v", got, err)
			continue
		}
		if len(p) != len(c.steps) {
			t.Errorf("%s parsed to %d segments, want %d", got, len(p), len(c.steps))
			continue
		}
		for i, s := range c.steps {
			if s.IsIndex {
				if p[i].Quoted {
					t.Errorf("%s: index segment %d came back quoted", got, i)
				}
			} else if p[i].Key != s.Key {
				t.Errorf("%s: segment %d key = %q, want %q", got, i, p[i].Key, s.Key)
			}
		}
	}
}
