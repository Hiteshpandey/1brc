package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"log"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("Require file path to be processed")
	}
	fd, err := os.Open(os.Args[1])
	if err != nil {
		panic(err)
	}
	defer fd.Close()

	reader := bufio.NewReader(fd)

	buf := make([]byte, 1024)
	start := 0 //tracking the start point of buffer. In cases where we want to preserve data after \n for next iteration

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
			byteIndex := bytes.IndexByte(tmpLine, '\n')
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
}
