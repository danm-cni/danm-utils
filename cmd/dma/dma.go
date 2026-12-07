// Command dma is the DANM Migration Assistant: it orchestrates the in-place migration of a DANM
// installation from one major release to another, one reviewable step at a time.
package main

import "github.com/danm-cni/danm-utils/pkg/dma/cli"

func main() {
	cli.Main()
}
