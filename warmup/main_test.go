package main

import (
	"os"
	"testing"
)

func TestSectionReader(t *testing.T) {
	fd, err := os.Open("customers-2000000.csv")
	if err != nil {
		t.Errorf("File opening errored")
	}
	defer fd.Close()

	SectionFileReader(bufferSize, fd, separtor)
}
