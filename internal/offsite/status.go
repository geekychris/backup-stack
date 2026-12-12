package offsite

import (
	"encoding/json"
	"time"
)

// Progress is a running copy's state, from restic's --json status lines.
type Progress struct {
	Phase            string    `json:"phase"` // mirror | backup | forget | check
	Percent          float64   `json:"percent"`
	BytesDone        int64     `json:"bytesDone"`
	BytesTotal       int64     `json:"bytesTotal"`
	FilesDone        int64     `json:"filesDone"`
	FilesTotal       int64     `json:"filesTotal"`
	SecondsRemaining int64     `json:"secondsRemaining,omitempty"`
	FirstRun         bool      `json:"firstRun,omitempty"`
	UpdatedAt        time.Time `json:"updatedAt"`
}

// Summary is restic backup's closing report.
type Summary struct {
	FilesNew, FilesChanged, FilesUnmodified int
	DataAdded                               int64
	TotalBytesProcessed                     int64
	SnapshotID                              string
}

// Line is one parsed --json line.
type Line struct {
	Kind     string // status | summary | error | other
	Progress *Progress
	Summary  *Summary
	Error    string
}

// ParseLine maps one restic --json line; unknown or malformed lines come
// back as Kind "other".
func ParseLine(b []byte) Line {
	var m struct {
		MessageType         string  `json:"message_type"`
		PercentDone         float64 `json:"percent_done"`
		TotalFiles          int64   `json:"total_files"`
		FilesDone           int64   `json:"files_done"`
		TotalBytes          int64   `json:"total_bytes"`
		BytesDone           int64   `json:"bytes_done"`
		SecondsRemaining    int64   `json:"seconds_remaining"`
		FilesNew            int     `json:"files_new"`
		FilesChanged        int     `json:"files_changed"`
		FilesUnmodified     int     `json:"files_unmodified"`
		DataAdded           int64   `json:"data_added"`
		DataAddedPacked     int64   `json:"data_added_packed"`
		TotalBytesProcessed int64   `json:"total_bytes_processed"`
		SnapshotID          string  `json:"snapshot_id"`
		Error               struct {
			Message string `json:"message"`
		} `json:"error"`
		During string `json:"during"`
		Item   string `json:"item"`
	}
	if json.Unmarshal(b, &m) != nil {
		return Line{Kind: "other"}
	}
	switch m.MessageType {
	case "status":
		return Line{Kind: "status", Progress: &Progress{
			Phase: "backup", Percent: m.PercentDone * 100, BytesDone: m.BytesDone, BytesTotal: m.TotalBytes,
			FilesDone: m.FilesDone, FilesTotal: m.TotalFiles, SecondsRemaining: m.SecondsRemaining,
		}}
	case "summary":
		added := m.DataAddedPacked
		if added == 0 {
			added = m.DataAdded
		}
		return Line{Kind: "summary", Summary: &Summary{
			FilesNew: m.FilesNew, FilesChanged: m.FilesChanged, FilesUnmodified: m.FilesUnmodified,
			DataAdded: added, TotalBytesProcessed: m.TotalBytesProcessed, SnapshotID: m.SnapshotID,
		}}
	case "error":
		msg := m.Error.Message
		if m.During != "" {
			msg = m.During + ": " + msg
		}
		if m.Item != "" {
			msg += " (" + m.Item + ")"
		}
		return Line{Kind: "error", Error: msg}
	}
	return Line{Kind: "other"}
}

// ExitKind classifies a restic exit code.
type ExitKind int

const (
	ExitOK            ExitKind = iota
	ExitIncomplete             // 3: snapshot made, some source files unreadable
	ExitNoRepo                 // 10
	ExitLocked                 // 11
	ExitWrongPassword          // 12
	ExitFatal                  // anything else
)

// Classify maps restic's documented exit codes.
func Classify(code int) ExitKind {
	switch code {
	case 0:
		return ExitOK
	case 3:
		return ExitIncomplete
	case 10:
		return ExitNoRepo
	case 11:
		return ExitLocked
	case 12:
		return ExitWrongPassword
	}
	return ExitFatal
}

// Describe is a short human reason for an exit kind.
func (k ExitKind) Describe() string {
	switch k {
	case ExitIncomplete:
		return "some files could not be read (incomplete snapshot)"
	case ExitNoRepo:
		return "repository does not exist"
	case ExitLocked:
		return "repository is locked"
	case ExitWrongPassword:
		return "wrong repository password"
	case ExitFatal:
		return "restic failed"
	}
	return "ok"
}
