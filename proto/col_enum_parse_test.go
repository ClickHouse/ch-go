package proto

import "testing"

// Test that ColEnum.parse rejects duplicate names or numbers,
// matching the behaviour required by the issue.
func TestColEnum_Parse_Duplicate(t *testing.T) {
    var e ColEnum
    // Duplicate number: same number, different names.
    dupNum := ColumnType("Enum8('a' = 1, 'b' = 1)")
    if err := e.parse(dupNum); err == nil {
        t.Fatalf("expected error for duplicate number, got nil")
    }
    // Duplicate name: same name, different numbers.
    dupName := ColumnType("Enum8('a' = 1, 'a' = 2)")
    if err := e.parse(dupName); err == nil {
        t.Fatalf("expected error for duplicate name, got nil")
    }
}
