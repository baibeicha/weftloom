package extproto

import (
	"embed"

	"github.com/bufbuild/protocompile"
)

//go:embed buf/validate/*.proto validate/*.proto
var FS embed.FS

// Resolver implements protocompile.SearchResult for embedded files.
type Resolver struct{}

func (r Resolver) FindFileByPath(pth string) (protocompile.SearchResult, error) {
	file, err := FS.Open(pth)
	if err != nil {
		return protocompile.SearchResult{}, err
	}
	return protocompile.SearchResult{Source: file}, nil
}
