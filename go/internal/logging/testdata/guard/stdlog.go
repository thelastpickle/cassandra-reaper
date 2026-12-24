package guard

import (
	"log"
	stdlog "log"
)

func std() {
	log.Printf("x %d", 1)
	stdlog.Println("y")
}
