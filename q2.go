package main

type Reader interface {
    Read(p []byte) (n int, err error)
}

type File struct {
}
func (f *File) Read(p []byte) (n int, err error) {
    // Implementation would go here
    return 0, nil
}

func main() {
    var r Reader
    var f File
    r = &f
}
