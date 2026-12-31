package main

import (
	"reflect"
	"testing"
)

func TestLoadTransmissionNodes(t *testing.T) {
	cases := []struct {
		name       string
		cutoff     Cutoff
		wantRows   []string
		wantCounts map[string]int64
	}{
		{
			name:     "full load",
			cutoff:   Cutoff{},
			wantRows: []string{"1:aa01", "3:aa01", "3:bb02", "4:ffff"},
			wantCounts: map[string]int64{
				"transmission_nodes: loaded":                               4,
				"transmissions: with node keys":                            3,
				"transmissions: without node keys":                         4,
				"transmission_nodes: decoded_json does not parse, no keys": 1,
			},
		},
		{
			name:     "only the transmissions the cutoff keeps",
			cutoff:   mustCutoff(t, "2026-03-03T00:00:00Z"),
			wantRows: []string{"3:aa01", "3:bb02", "4:ffff"},
			wantCounts: map[string]int64{
				"transmission_nodes: loaded":                               3,
				"transmissions: with node keys":                            2,
				"transmissions: without node keys":                         1,
				"transmission_nodes: decoded_json does not parse, no keys": 1,
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tx, report := loadInto(t, seedWindow(t), c.cutoff)
			got := queryStrings(t, tx, `SELECT transmission_id || ':' || pubkey FROM transmission_nodes ORDER BY transmission_id, pubkey`)
			if !reflect.DeepEqual(got, c.wantRows) {
				t.Errorf("transmission_nodes = %v, want %v", got, c.wantRows)
			}
			expectCounts(t, report, c.wantCounts)
		})
	}
}

func TestLoadTransmissionNodesKeepsAKeyWithNoNodeRow(t *testing.T) {
	tx, _ := loadInto(t, seedWindow(t), Cutoff{})
	got := queryStrings(t, tx, `SELECT count(*)::text FROM transmission_nodes tn
		WHERE NOT EXISTS (SELECT 1 FROM nodes n WHERE n.public_key = tn.pubkey)`)
	if want := []string{"1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("keys with no node row = %v, want %v (ffff names no loaded node and is kept)", got, want)
	}
}
