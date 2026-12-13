package pikpak

import (
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
)

type Addition struct {
	driver.RootID
	PersonalAccessToken string `json:"personal_access_token" help:"Optional PikPak personal access token (without Bearer). Takes precedence over account login and refresh token. Replace manually when expired."`
	Username            string `json:"username" required:"false"`
	Password            string `json:"password" required:"false"`
	Platform            string `json:"platform" required:"true" default:"web" type:"select" options:"android,web,pc"`
	RefreshToken        string `json:"refresh_token" required:"false" default:""`
	CaptchaToken        string `json:"captcha_token" default:""`
	DeviceID            string `json:"device_id"  required:"false" default:""`
	DisableMediaLink    bool   `json:"disable_media_link" default:"true"`
	SkipVerification    bool   `json:"skip_verification" default:"false" help:"ignore the human verification URL returned by the captcha API instead of failing; enabling this may trigger PikPak risk control"`
}

var config = driver.Config{
	Name:      "PikPak",
	LocalSort: true,
}

func init() {
	op.RegisterDriver(func() driver.Driver {
		return &PikPak{}
	})
}
