package model

import (
	"testing"
	"time"
)

func sampleLog() Log {
	return Log{Service: "checkout", Time: time.Unix(1, 5), SeverityNumber: 17, Body: "order failed",
		TraceID: "aa", SpanID: "bb", Attributes: map[string]string{"a": "1", "b": "2"}, Resource: map[string]string{"r": "x"}}
}

func TestLogIDIsStable(t *testing.T) {
	for i := 0; i < 50; i++ { // map order changes between runs of the loop
		if LogID(sampleLog(), 0) != LogID(sampleLog(), 0) {
			t.Fatal("the same line got two IDs")
		}
	}
}

func TestLogIDTellsLinesApart(t *testing.T) {
	base := LogID(sampleLog(), 0)
	if LogID(sampleLog(), 1) == base {
		t.Error("a second identical line must get its own ID")
	}
	changes := map[string]func(*Log){
		"service":   func(l *Log) { l.Service = "cart" },
		"time":      func(l *Log) { l.Time = l.Time.Add(1) },
		"severity":  func(l *Log) { l.SeverityNumber = 9 },
		"body":      func(l *Log) { l.Body = "order ok" },
		"trace":     func(l *Log) { l.TraceID = "ab" },
		"span":      func(l *Log) { l.SpanID = "bc" },
		"attribute": func(l *Log) { l.Attributes = map[string]string{"a": "1", "b": "3"} },
		"moved":     func(l *Log) { l.Attributes, l.Resource = l.Resource, l.Attributes },
	}
	for name, change := range changes {
		l := sampleLog()
		change(&l)
		if LogID(l, 0) == base {
			t.Errorf("%s: a different line got the same ID", name)
		}
	}
}
