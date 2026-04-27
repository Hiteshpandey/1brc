package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"log"
	"os"
	"runtime"
	"sync"
)

type Boundary struct {
	Begin int
	End   int
}

func main() {
	var workers = runtime.NumCPU()
	if len(os.Args) < 2 {
		log.Fatal("Require file path to be processed")
	}
	separator := byte('\n')
	startReader(65536, os.Args[1], workers, separator)
}

func startReader(bufferSize int, filePath string, workers int, separtor byte) {
	fmt.Println("-- STARTING CHUNKWISE FILE READER --")
	fd, err := os.Open(filePath)
	fmt.Println("-- Reading file: ", filePath)
	if err != nil {
		log.Panicln(err)
	}
	defer fd.Close()

	fileStat, _ := fd.Stat()
	fileSize := fileStat.Size()
	fmt.Println("-- File size Bytes: ", fileSize)

	chunkSize := fileSize / int64(workers)
	fmt.Println("-- File chunk size: ", chunkSize)

	fmt.Println("-- File size MBs: ", fileSize/chunkSize)

	boundaries := getBoundaries(fd, int(chunkSize), 4096, int(fileSize), separtor)
	fmt.Println("-- Boundaries created: ", boundaries)

	var wg sync.WaitGroup
	for _, v := range boundaries {
		wg.Add(1)
		sectionReader := io.NewSectionReader(fd, int64(v.Begin), int64(v.End-v.Begin)) // the SectionFileReader reads from beginBoundary but the next parameter is how many bytes to read. to calculate that we can simply calculate the difference between starting byte and ending byte to find number of bytes to read.
		go SectionFileReader(bufferSize, sectionReader, separtor, &wg)
	}

	wg.Wait()
}

func SectionFileReader(bufferSize int, sr io.Reader, separator byte, wg *sync.WaitGroup) {
	buf := make([]byte, bufferSize)
	start := 0 //tracking the start point of buffer. In cases where we want to preserve data after \n for next iteration

	reader := bufio.NewReader(sr) // pass section reader to buffered reader

	for {
		linesRead, err := reader.Read(buf[start:cap(buf)]) // read from data and into the buffer after start position, if there's some residue data, read to index after the preserved data from past iteration
		// cap(buf) will ensure that the buffer reader sees all memory location while assigning bytes, since it is dependent on the length of the byte
		if linesRead == 0 {
			if err == io.EOF {
				// Check if after all operations, there's still pending value in the buffer, print it.
				if start > 0 {
					fmt.Println(string(buf[:start]))
				}
				break
			}
			if err != nil {
				log.Panicln(err)
				break
			}
		}
		tmpLine := buf[:start+linesRead] // only setting array length to values till the lenght of values read. else the data after the length that might be data garbage will be seen to us like padded 0s where data is not there, we just fetch data we are getting.
		// in case of already some values left from previous iteration, the start will be index of pending data , after which new values will be added, overriding the values we don't need, used in the previous iteration

		// only want data till \n for this row
		for {
			byteIndex := bytes.IndexByte(tmpLine, separator)
			if byteIndex == -1 {
				copy(buf, tmpLine) // very critical for copying leftover data to our buffer, this appends our data to head of the buffer without reducing the buffer size
				// now the buf still has the original data read from read filling all it slices size of the read word, but we move the left over data to the front
				// this will make the data we want in the front with size being the tail index of that data, and rest of the data in slice is the original data getting overlapped with the traildata in the front, that is now garbage for us, since we aready used it to print.
				// in the next iteration the data will read from start index onwards, avoiding overriding the trail data we want
				start = len(tmpLine) // no \n found, we are preserving this data in buffer, next loop we will read and append data after this start value
				break                // go back to main for loop
			}
			fmt.Println(string(tmpLine[:byteIndex])) // Print till \n
			tmpLine = tmpLine[byteIndex+1:]          // Break the values, put data after the printed values in the tempbuffer
		}
	}
	wg.Done()
}

func getBoundaries(fd *os.File, chunksize, bufferSize, fileSize int, separator byte) []Boundary {
	tbuf := make([]byte, bufferSize)
	boundaries := []Boundary{}
	var start = 0
	var end = 0
	for end < fileSize {
		// Calculate initial chunk
		end = start + chunksize
		sreader := io.NewSectionReader(fd, int64(end), int64(end+bufferSize))
		read, err := sreader.ReadAt(tbuf, 0)
		if read == 0 {
			if err == io.EOF {
				boundaries = append(boundaries, Boundary{Begin: start, End: fileSize})
				break
			}
			if err != nil {
				log.Panicln(err)
			}
		}
		pos := bytes.IndexByte(tbuf, separator)
		if pos == -1 {
			// WARNING: need to handle if \n not found in current bytes or till till eof
			boundaries = append(boundaries, Boundary{Begin: start, End: fileSize})
			break
		}

		boundaries = append(boundaries, Boundary{Begin: start, End: end + pos})
		start = end + pos + 1
	}

	return boundaries
}
