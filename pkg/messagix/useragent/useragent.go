package useragent

const DPR = "1"
const BrowserName = "Chrome"
const ChromeVersion = "157"
const ChromeVersionFull = ChromeVersion + ".0.8103.78"
// ==== GEEKSEND PATCH（唯一的本地改动，务必保持这段集中在这里） ====
//
// 同步上游的规则（2026-12-06 约定）：
//  1. 上游若改 UA 字符串 → 只同步到 DefaultUserAgent，本段其余内容不动；
//  2. 上游若新增引用 UA 的代码 → 自动读到 UserAgent 变量，无需再改；
//  3. 不要在其它文件里再写 UA 常量/变量，保持「一处可改、其余零冲突」。
//  4. 默认行为与上游一致：不调 SetUserAgent 时 UserAgent == DefaultUserAgent。
//
// ==== END GEEKSEND PATCH ====

// UserAgent 默认 UA（库原生）。改为 var 以便宿主进程替换成目标指纹；
// 设计上**只提供这一个改动点**：所有调用点继续引用 useragent.UserAgent，
// 不需要上游任何文件改动 —— 便于持续拉取上游更新（diff 只有这一处）。
var UserAgent = DefaultUserAgent

// DefaultUserAgent 库原生 UA（Linux Chrome），作为未设置时的兜底。
const DefaultUserAgent = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + ChromeVersion + ".0.0.0 Safari/537.36"

// SetUserAgent 由宿主进程（Geeksend omni）在创建 client 前调用，
// 设成目标身份的指纹 UA；空串=恢复默认。
func SetUserAgent(ua string) {
	if ua == "" {
		UserAgent = DefaultUserAgent
		return
	}
	UserAgent = ua
}
const SecCHUserAgent = `"Not-A.Brand";v="99", "Google Chrome";v="` + ChromeVersion + `", "Chromium";v="` + ChromeVersion + `"`
const SecCHFullVersionList = `"Not-A.Brand";v="99.0.0.0", "Google Chrome";v="` + ChromeVersionFull + `", "Chromium";v="` + ChromeVersionFull + `"`
const OSName = "Linux"
const OSVersion = ""
const SecCHPlatform = `"` + OSName + `"`
const SecCHPlatformVersion = `"` + OSVersion + `"`
const SecCHMobile = "?0"
const SecCHModel = `""`
const SecCHPrefersColorScheme = "light"

const IGAndroidAppVersion = "454.0.0.54.77"
const IGAndroidBuildNumber = "1105698528"
const IGAndroidOSVersion = "14"
const IGAndroidUserAgent = "Instagram " + IGAndroidAppVersion + " Android (34/" + IGAndroidOSVersion + "; 480dpi; 1344x2992; Google/google; Pixel 8 Pro; husky; husky; en_US; " + IGAndroidBuildNumber + ")"
const IGAndroidCapabilities = "3brTv10C"
const IGAndroidAppID = "567067343352427"

const MessengerLiteIOSAppID = "437626316973788"
const MessengerLiteIOSAccessToken = MessengerLiteIOSAppID + "|3e1a7033ae7883bfb31f35375bad9c7a"
const MessengerLiteIOSUserAgent = "LightSpeed [FBAN/MessengerLiteForiOS;FBAV/586.0.0.32.108;FBBV/1105932679;FBDV/iPhone10,3;FBMD/iPhone;FBSN/iOS;FBSV/16.7.2;FBSS/3;FBCR/;FBID/phone;FBLC/en_US;FBOP/0]"

const MessengerLiteAndroidAppID = "256002347743983"
const MessengerLiteAndroidAccessToken = MessengerLiteAndroidAppID + "|374e60f8b9bb6b8cbb30f78030438895"
const MessengerLiteAndroidMajorVersion = "587"
const MessengerLiteAndroidOSVersion = "16"
const MessengerLiteAndroidDevice = "Pixel 7"
const MessengerLiteAndroidUserAgent = "Dalvik/2.1.0 (Linux; U; Android " + MessengerLiteAndroidOSVersion + "; " + MessengerLiteAndroidDevice + " Build/BP2A.250805.005) [FBAN/Orca-Android;FBAV/" + MessengerLiteAndroidMajorVersion + ".0.0.54.96;FBPN/com.facebook.orca;FBLC/en_US;FBBV/1111334203;FBCR/Tello;FBMF/Google;FBBD/google;FBDV/" + MessengerLiteAndroidDevice + ";FBSV/" + MessengerLiteAndroidOSVersion + ";FBCA/arm64-v8a:null;FBDM/{density=2.625,width=1080,height=2400};FB_FW/1;]"
const MessengerLiteAndroidBuild = 347415355
const MobileChromeUserAgent = "Mozilla/5.0 (Linux; Android " + MessengerLiteAndroidOSVersion + "; " + MessengerLiteAndroidDevice + ") AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + ChromeVersion + ".0.0.0 Mobile Safari/537.36"

const IGDUserAgent = "WMI Web"

const ASBDID = "359341"
