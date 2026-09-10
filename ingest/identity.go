package ingest

import (
	"crypto/md5"
	"encoding/hex"
	"strconv"
	"strings"
)

// RFIDReadID is the existing Feibot live/CSV identity, also used by new
// antenna-aware edge sessions. Changing this formula is a data migration.
func RFIDReadID(board, epc string, timeMS int64, antenna int) string {
	return identityMD5(board + strings.ToUpper(strings.TrimSpace(epc)) + strconv.FormatInt(timeMS, 10) + strconv.Itoa(antenna))
}

// LegacyPlateReadID preserves historical plate IDs, including EPC case and the
// absence of antenna. Never regenerate legacy queue rows under RFIDReadID.
func LegacyPlateReadID(board, epc string, timeMS int64) string {
	return identityMD5(board + epc + strconv.FormatInt(timeMS, 10))
}

func identityMD5(value string) string {
	sum := md5.Sum([]byte(value))
	return hex.EncodeToString(sum[:])
}
