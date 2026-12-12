package common

import "testing"

func TestRandomString(t *testing.T) {
	t.Log(RandomString(16))
}

func TestHashPassword(t *testing.T) {
	password, err := HashPassword("123456")
	t.Log(password, err)

	t.Log(CheckPassword("123456", password))

}

func TestCheckPassword(t *testing.T) {
}
