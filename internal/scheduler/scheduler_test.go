package scheduler

import "testing"

func TestWeightedFairScheduling(t *testing.T) {
	s := New()
	s.SetWeight("tenant-a", 3)
	s.SetWeight("tenant-b", 1)
	for i := 0; i < 100; i++ {
		s.Enqueue(Item{TenantID: "tenant-a", Key: "a", Value: i})
		s.Enqueue(Item{TenantID: "tenant-b", Key: "b", Value: i})
	}

	counts := map[string]int{}
	for i := 0; i < 40; i++ {
		item, ok := s.Next()
		if !ok {
			t.Fatal("scheduler became empty")
		}
		counts[item.TenantID]++
	}
	if counts["tenant-a"] != 30 || counts["tenant-b"] != 10 {
		t.Fatalf("service ratio = %#v, want A=30 B=10", counts)
	}
}

func TestIdleTenantDoesNotBlockBusyTenant(t *testing.T) {
	s := New()
	s.SetWeight("tenant-a", 3)
	s.SetWeight("tenant-b", 1)
	s.Enqueue(Item{TenantID: "tenant-b", Key: "b"})
	item, ok := s.Next()
	if !ok || item.TenantID != "tenant-b" {
		t.Fatalf("first available work = %#v, %v", item, ok)
	}
}

func TestNoisyNeighbourDoesNotPushSmallTenantBehindLargeBacklog(t *testing.T) {
	s := New()
	s.SetWeight("tenant-a", 1)
	s.SetWeight("tenant-b", 1)
	for i := 0; i < 100000; i++ {
		s.Enqueue(Item{TenantID: "tenant-a", Key: "a", Value: i})
	}
	for i := 0; i < 10; i++ {
		s.Enqueue(Item{TenantID: "tenant-b", Key: "b", Value: i})
	}
	positions := make([]int, 0, 10)
	for i := 0; i < 100; i++ {
		item, ok := s.Next()
		if !ok {
			t.Fatal("scheduler became empty")
		}
		if item.TenantID == "tenant-b" {
			positions = append(positions, i)
			if len(positions) == 10 {
				break
			}
		}
	}
	if len(positions) != 10 || positions[0] > 1 || positions[9] > 19 {
		t.Fatalf("tenant B positions = %v", positions)
	}
}

func TestFairPickerKeepsWeightedCursorAcrossSnapshots(t *testing.T) {
	p := NewFairPicker()
	p.SetWeight("tenant-a", 3)
	p.SetWeight("tenant-b", 1)
	items := []Item{
		{TenantID: "tenant-a", Key: "a"},
		{TenantID: "tenant-b", Key: "b"},
	}
	counts := map[string]int{}
	for i := 0; i < 40; i++ {
		item, ok := p.Pick(items)
		if !ok {
			t.Fatal("picker returned no candidate")
		}
		counts[item.TenantID]++
	}
	if counts["tenant-a"] != 30 || counts["tenant-b"] != 10 {
		t.Fatalf("snapshot service ratio = %#v, want A=30 B=10", counts)
	}
}
