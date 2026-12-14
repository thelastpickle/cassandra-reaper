package management

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestEndpointSnitchInfo_KnownHostCachedAcrossProxies(t *testing.T) {
	s := NewEndpointSnitchInfo()
	p1 := &scriptedProxy{datacenters: map[string]string{"10.0.0.1": "dc1"}}
	p2 := &scriptedProxy{datacenters: map[string]string{"10.0.0.1": "dc2"}}
	ctx := context.Background()

	for _, p := range []*scriptedProxy{p1, p2, p1} {
		dc, err := s.GetDataCenter(ctx, p, "10.0.0.1")
		if err != nil || dc != "dc1" {
			t.Fatalf("GetDataCenter = %q, %v; want dc1, nil", dc, err)
		}
	}
	if n := p1.callCount("GetDatacenter") + p2.callCount("GetDatacenter"); n != 1 {
		t.Fatalf("proxy GetDatacenter calls = %d; want 1", n)
	}
}

func TestEndpointSnitchInfo_UnknownHostIsErrorAndNotCached(t *testing.T) {
	s := NewEndpointSnitchInfo()
	p := &scriptedProxy{datacenters: map[string]string{}}
	ctx := context.Background()

	_, err := s.GetDataCenter(ctx, p, "10.0.0.9")
	if err == nil || err.Error() != "CacheLoader returned null for key 10.0.0.9." {
		t.Fatalf("err = %v; want CacheLoader returned null for key 10.0.0.9.", err)
	}
	p.datacenters["10.0.0.9"] = "dc3"
	if dc, err := s.GetDataCenter(ctx, p, "10.0.0.9"); err != nil || dc != "dc3" {
		t.Fatalf("second GetDataCenter = %q, %v; want dc3, nil", dc, err)
	}
}

func TestEndpointSnitchInfo_LoaderErrorWrapped(t *testing.T) {
	boom := errors.New("boom")
	p := &scriptedProxy{datacenterErr: boom}
	_, err := NewEndpointSnitchInfo().GetDataCenter(context.Background(), p, "h")
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v; want wrapping boom", err)
	}
}

func TestEndpointSnitchInfo_OfProxyUsesUntranslatedHost(t *testing.T) {
	p := &scriptedProxy{untranslated: "10.0.0.2", datacenters: map[string]string{"10.0.0.2": "dc2"}}
	dc, err := NewEndpointSnitchInfo().GetDataCenterOfProxy(context.Background(), p)
	if err != nil || dc != "dc2" {
		t.Fatalf("GetDataCenterOfProxy = %q, %v; want dc2, nil", dc, err)
	}
	if p.callCount("GetUntranslatedHost") != 1 {
		t.Fatal("GetUntranslatedHost not called")
	}
}

func TestEndpointSnitchInfo_OfProxyUntranslatedHostError(t *testing.T) {
	boom := errors.New("boom")
	p := &scriptedProxy{untranslatedErr: boom}
	if _, err := NewEndpointSnitchInfo().GetDataCenterOfProxy(context.Background(), p); !errors.Is(err, boom) {
		t.Fatalf("err = %v; want boom", err)
	}
}

func TestEndpointSnitchInfo_Clear(t *testing.T) {
	s := NewEndpointSnitchInfo()
	p := &scriptedProxy{datacenters: map[string]string{"h": "dc1"}}
	_, _ = s.GetDataCenter(context.Background(), p, "h")
	s.clear()
	_, _ = s.GetDataCenter(context.Background(), p, "h")
	if p.callCount("GetDatacenter") != 2 {
		t.Fatalf("calls = %d; want 2", p.callCount("GetDatacenter"))
	}
}

func TestGetTokensByNode_GroupsAndSortsNumerically(t *testing.T) {
	p := &scriptedProxy{tokenToEndpoint: map[string]string{
		"10": "a", "-5": "a", "2": "a", "7": "b",
	}}
	got, err := getTokensByNode(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{"a": {"-5", "2", "10"}, "b": {"7"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestGetTokensByNode_NonNumericTokensSortAsStrings(t *testing.T) {
	p := &scriptedProxy{tokenToEndpoint: map[string]string{"b0": "a", "a1": "a", "5": "a"}}
	got, err := getTokensByNode(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"5", "a1", "b0"}; !reflect.DeepEqual(got["a"], want) {
		t.Fatalf("got %v, want %v", got["a"], want)
	}
}

func TestGetTokensByNode_NilMapIsError(t *testing.T) {
	_, err := getTokensByNode(context.Background(), &scriptedProxy{})
	if err == nil || !strings.Contains(err.Error(), "token") {
		t.Fatalf("err = %v; want an error about the token map", err)
	}
}
