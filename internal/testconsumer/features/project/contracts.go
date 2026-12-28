// Package project supplies the project contract for lifecycle tests.
package project

type Event struct{}

type View struct{}

func Order(event Event) (string, int64) {
	return "", 0
}

func Project(view View, event Event) (View, error) {
	return view, nil
}
