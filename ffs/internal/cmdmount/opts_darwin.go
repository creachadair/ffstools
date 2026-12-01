//go:build darwin

package cmdmount

import (
	"time"

	"github.com/hanwen/go-fuse/v3/fs"
)

var fuseOptions = fs.Options{
	Options:      []string{"volname=FFS", "noappledouble"},
	FsName:       "ffs",
	Name:         "ffs",
	EntryTimeout: new(time.Second),
	AttrTimeout:  new(time.Second),
}
