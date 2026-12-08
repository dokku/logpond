package catalog

import (
	"context"
	"errors"
	"testing"
)

func TestSavedQueries_InsertListDelete(t *testing.T) {
	ctx := context.Background()
	c, err := Open(ctx, tempCatalogPath(t), nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer c.Close()

	for _, q := range []SavedQuery{
		{ID: "sq-2", Name: "beta", QueryJSON: `{"q":"b"}`},
		{ID: "sq-1", Name: "Alpha", QueryJSON: `{"q":"a"}`},
	} {
		if err := c.InsertSavedQuery(ctx, q); err != nil {
			t.Fatalf("insert %s: %v", q.Name, err)
		}
	}

	err = c.InsertSavedQuery(ctx, SavedQuery{ID: "sq-3", Name: "beta", QueryJSON: `{}`})
	if !errors.Is(err, ErrSavedQueryNameTaken) {
		t.Fatalf("duplicate name: err = %v, want ErrSavedQueryNameTaken", err)
	}

	list, err := c.ListSavedQueries(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 2 || list[0].Name != "Alpha" || list[1].Name != "beta" {
		t.Fatalf("list = %+v, want Alpha then beta", list)
	}
	if list[0].QueryJSON != `{"q":"a"}` || list[0].CreatedAt.IsZero() {
		t.Errorf("row = %+v, want stored query and created_at", list[0])
	}

	ok, err := c.DeleteSavedQuery(ctx, "sq-1")
	if err != nil || !ok {
		t.Fatalf("delete sq-1: ok=%v err=%v", ok, err)
	}
	ok, err = c.DeleteSavedQuery(ctx, "sq-1")
	if err != nil || ok {
		t.Fatalf("delete sq-1 again: ok=%v err=%v, want false", ok, err)
	}
}
