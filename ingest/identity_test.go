package ingest

import "testing"

func TestRFIDIdentityKeepsExistingFeibotGolden(t *testing.T) {
	for _, epc := range []string{"E2801191A5030060ACB82CBD", " e2801191a5030060acb82cbd "} {
		if got := RFIDReadID("Feibot:U659", epc, 1777113914456, 2); got != "3fced29a342bdf6cf7050320c088f951" {
			t.Fatal(got)
		}
	}
	if RFIDReadID("board", "ABCDEF", 1, 1) == RFIDReadID("board", "ABCDEF", 1, 2) {
		t.Fatal("antenna missing from new identity")
	}
	if LegacyPlateReadID("board", "abcdef", 1) == LegacyPlateReadID("board", "ABCDEF", 1) {
		t.Fatal("legacy case was normalized")
	}
}
