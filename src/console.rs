//! The control page's settings (控制台“规则吃单”一组, as in huice): what can be changed while the service runs, how each is shown,
//! and the saved values laid over the deploy's settings file.
//!
//! A value saved here (control:settings in the store) is in force at once and after a restart, over the settings file's;
//! "恢复部署设置" drops it. A save is checked whole, as a start is: a wrong value changes nothing and says why. The mode is not
//! here — it has its own switch, never above the settings file's RULE_TAKER; nor are the keys, the wallet or the chain.
use crate::clock::day_spans_text;
use crate::config::{Env, RULE_LIVE_KEYS, RULE_SETTING_KEYS, RuleSettings, bounded};
use crate::rules::{RULES, Rule, live_price_of, market_name};
use crate::util::g;
use indexmap::IndexMap;
use serde_json::{Value, json};

pub const SAVED: &str = "control:settings";

pub struct Field {
    pub key: &'static str,
    pub label: &'static str,
    pub kind: &'static str,
    pub presets: Value,
    pub unit: &'static str,
    pub zero: &'static str,
    pub help: &'static str,
}

fn f(
    key: &'static str,
    label: &'static str,
    kind: &'static str,
    presets: Value,
    unit: &'static str,
    zero: &'static str,
    help: &'static str,
) -> Field {
    Field { key, label, kind, presets, unit, zero, help }
}

fn onoff() -> Value {
    json!([["on", "开"], ["off", "关"]])
}

/// (group, fields) as the page shows them.
pub fn groups() -> Vec<(&'static str, Vec<Field>)> {
    vec![
        (
            "黄金",
            vec![
                f(
                    "RULE_GOLD",
                    "黄金规则",
                    "choice",
                    onoff(),
                    "",
                    "",
                    "on = 做黄金的规则（价格设为 0 的那条不做）；off = 黄金一条都不做",
                ),
                f(
                    "RULE_GOLD_SHARES",
                    "每场最多买多少份",
                    "number",
                    json!(["10", "20", "50", "100", "200", "500"]),
                    "份",
                    "",
                    "1～100000：一个 15 分钟场次最多买这么多份（盘前、盘中、几张单合计）。卖单够多（≥20 份且不少于还能买的 1/4）时一张单就按这一场还能买的全部份数下；USDT 不够时按买得起的份数下",
                ),
                f(
                    "RULE_GOLD_SHUT_CENTS",
                    "休市 4 档：买涨不高于",
                    "number",
                    json!(["0", "55", "58", "60", "65"]),
                    "¢",
                    "不做",
                    "纽约 17:00–17:45、周一至周四 CME 每天休市的 4 个 15 分钟（北京冬令时 06:00–06:45，夏令时 05:00–05:45）：2025-12 至 2026-11 涨占 90%（6 月起指数在休市时也在动，涨占 84%）。下面 4 项可以给每一场单独设价",
                ),
                f(
                    "RULE_GOLD_SHUT_1700_CENTS",
                    "休市 4 档·第 1 场（纽约 17:00）",
                    "number",
                    json!(["0", "55", "58", "60"]),
                    "¢",
                    "开场前不买",
                    "北京冬令时 06:00（夏令时 05:00）这一场开场前的最高价；空 = 和上面“休市 4 档”一样（/reset 设置名 回到空）。0 = 这一场开场前不买（盘中照“休市 4 档·盘中”）。5–11 月这一场涨 94%，12 月到 21 日 9/12",
                ),
                f(
                    "RULE_GOLD_SHUT_1715_CENTS",
                    "休市 4 档·第 2 场（纽约 17:15）",
                    "number",
                    json!(["0", "55", "58", "60"]),
                    "¢",
                    "开场前不买",
                    "北京冬令时 06:15（夏令时 05:15）这一场开场前的最高价；空 = 和上面一样，0 = 这一场开场前不买。5–11 月涨 88%，12 月到 21 日 8/12",
                ),
                f(
                    "RULE_GOLD_SHUT_1730_CENTS",
                    "休市 4 档·第 3 场（纽约 17:30）",
                    "number",
                    json!(["0", "55", "58", "60"]),
                    "¢",
                    "开场前不买",
                    "北京冬令时 06:30（夏令时 05:30）这一场开场前的最高价；空 = 和上面一样，0 = 这一场开场前不买。5–11 月涨 81%，12 月到 21 日 7/12",
                ),
                f(
                    "RULE_GOLD_SHUT_1745_CENTS",
                    "休市 4 档·第 4 场（纽约 17:45）",
                    "number",
                    json!(["0", "52", "55", "58"]),
                    "¢",
                    "开场前不买",
                    "北京冬令时 06:45（夏令时 05:45）这一场开场前的最高价；空 = 和上面一样，0 = 这一场开场前不买。5–11 月涨 74%（按 59¢ 买不亏要 60%），12 月到 21 日只有 4/12，最近 20 个晚上 11/20",
                ),
                f(
                    "RULE_GOLD_SHUT_LIVE_CENTS",
                    "休市 4 档·盘中：买涨不高于",
                    "number",
                    json!(["0", "60", "70", "80", "90"]),
                    "¢",
                    "盘中不做",
                    "开场后也吃：币安指数比这一场的起点高 0.005% 以上（涨已经领先）时才买；开场后第 1 分钟最高按盘前的价格；和盘前共用每场份数。建议不超过 80¢",
                ),
                f(
                    "RULE_GOLD_HEDGE_CENTS",
                    "休市跌后买跌：开场前不高于",
                    "number",
                    json!(["0", "50", "55", "58"]),
                    "¢",
                    "不做",
                    "北京冬令时 06:15、06:30、06:45 这三场（夏令时早一小时）：上一个 15 分钟跌了，这一场就买跌。开场前 60 秒起看，指数比上一个 15 分钟的起点低 0.5 基点以上才买，到开场前 15 秒。2026-05～11 上一场收跌后这一场跌 72%（43 场），12 月到 21 日 9/12。和“休市 4 档”买的涨分开记，同一场可以两边都有",
                ),
                f(
                    "RULE_GOLD_HEDGE_LIVE_CENTS",
                    "休市跌后买跌·盘中：不高于",
                    "number",
                    json!(["0", "50", "55", "60"]),
                    "¢",
                    "盘中不做",
                    "开场后 3～60 秒接着买：上一个 15 分钟正式收跌、指数没比这一场起点高 0.5 基点以上才买（第 1 分钟就按这个价，不受开场前价格限制）",
                ),
                f(
                    "RULE_GOLD_HEDGE_SHARES",
                    "休市跌后买跌：每场最多份数",
                    "number",
                    json!(["0", "50", "100", "150", "300"]),
                    "份",
                    "同“每场最多买多少份”",
                    "0～100000：这条规则每场最多买多少份（开场前、盘中合计）；0 = 和上面黄金的“每场最多买多少份”一样",
                ),
                f(
                    "RULE_GOLD_START",
                    "休市开场溢价：开关",
                    "choice",
                    json!([["off", "不做"], ["paper", "只记录（按当时盘口记下会买多少，不下单）"], ["on", "真买"]]),
                    "",
                    "",
                    "休市 4 档那四场，开场那一刻币安标记价比指数高 7 基点以上，就在开场后 60 秒内买涨。币安存档 2026-05-11～12-22 这样的 150 场涨了 145 场，9 月以来 89 场涨了 84 场（平均一个早上 1.2 场）；按 75¢ 买要对 75.5% 才不亏。那时盘口有没有这个价没有历史可查：先只记录看一两周",
                ),
                f(
                    "RULE_GOLD_START_CENTS",
                    "休市开场溢价：买涨不高于",
                    "number",
                    json!(["65", "70", "75", "80"]),
                    "¢",
                    "",
                    "1～95：开场后 60 秒内的最高买价（不受开场前价格限制）",
                ),
                f(
                    "RULE_GOLD_START_BPS",
                    "休市开场溢价：溢价至少",
                    "number",
                    json!(["5", "7", "8", "10"]),
                    "基点",
                    "",
                    "0.5～100：开场那一刻币安标记价比指数高多少才买；买的时候也还要有这么高（标记价跌下来就不买）",
                ),
                f(
                    "RULE_GOLD_START_SHARES",
                    "休市开场溢价：每场最多份数",
                    "number",
                    json!(["0", "50", "100", "150", "300"]),
                    "份",
                    "同“每场最多买多少份”",
                    "0～100000：这条规则每场最多买多少份，和休市 4 档开场前买的分开算；0 = 和上面黄金的“每场最多买多少份”一样",
                ),
                f(
                    "RULE_GOLD_OPEN_CENTS",
                    "开盘第一档：买跌不高于",
                    "number",
                    json!(["0", "45", "48", "50", "52"]),
                    "¢",
                    "不做",
                    "纽约 18:00、周一至周四每天重新开盘的第一个 15 分钟（北京冬令时 07:00，夏令时 06:00；周一早上那场不做）：2026 年 1–4 月跌只占 37%，5–11 月 75%，12 月到 21 日 7/12，最近 20 个晚上 12/20。按 56¢ 买不亏要约 57%",
                ),
                f(
                    "RULE_GOLD_OPEN_LIVE_CENTS",
                    "开盘第一档·盘中：买跌不高于",
                    "number",
                    json!(["0", "60", "70", "80", "90"]),
                    "¢",
                    "盘中不做",
                    "开场后也吃：币安指数比这一场的起点低 0.02% 以上（跌已经领先）时才买；开场后第 1 分钟最高按盘前的价格",
                ),
                f(
                    "RULE_GOLD_LIVE_JUDGE",
                    "黄金盘中：怎么判断",
                    "choice",
                    json!([["lead", "指数领先起点（原来的）"], ["premium", "按币安价差（同原油）"]]),
                    "",
                    "",
                    "黄金两条盘中吃单（休市 4 档、开盘第一档）开场后什么时候买。lead：币安指数比起点领先上面写的幅度就买（原来的做法）。premium：和原油一样，按指数已经走的 + 币安标记价相对指数的溢价还会把它拉多远，算预期领先，到“黄金盘中·门槛”才买。2026-05～12 的数据：休市 4 档 lead 赢 96.7%（每天 3.2 场）、premium 98.8%（每天 1.4 场）；开盘第一档 87.5% / 91.5%",
                ),
                f(
                    "RULE_GOLD_LIVE_BPS",
                    "黄金盘中·门槛（按价差时）",
                    "number",
                    json!(["1", "3", "5", "8"]),
                    "基点",
                    "",
                    "0.5～100（1 基点 = 0.01%）：按价差判断时，预期领先到这个数才买。越大越准、场次越少（休市 4 档：3 → 每天 1.4 场赢 98.8%，5 → 每天 0.4 场；开盘第一档：3 → 91.5%，5 → 96.2%）",
                ),
                f(
                    "RULE_GOLD_LIVE_MID_BPS",
                    "黄金盘中·中性点（按价差时）",
                    "number",
                    json!(["0.6", "0", "-1"]),
                    "基点",
                    "",
                    "-50～50：溢价在这里时黄金指数在休市里基本不动（2026-05～12 的数据：+0.6 左右）",
                ),
                f(
                    "RULE_GOLD_0515_CENTS",
                    "纽约 05:15：买跌不高于",
                    "number",
                    json!(["0", "50", "55", "58"]),
                    "¢",
                    "不做",
                    "纽约 05:15–05:30、周一至周五（北京冬令时 18:15，夏令时 17:15）：伦敦上午定盘前，2026 年跌占 65%",
                ),
                f(
                    "RULE_GOLD_0500_CENTS",
                    "纽约 05:00：买涨不高于",
                    "number",
                    json!(["0", "50", "52", "55"]),
                    "¢",
                    "不做",
                    "纽约 05:00–05:15、周一至周五（北京冬令时 18:00）：涨占 62%；按全部时段扫出来的，建议先只记录",
                ),
                f(
                    "RULE_GOLD_1645_CENTS",
                    "休市前一档：买涨不高于",
                    "number",
                    json!(["0", "50", "52", "55"]),
                    "¢",
                    "不做",
                    "纽约 16:45–17:00、周一至周五（北京冬令时 05:45）：涨占 60%（周二只有 44%）；建议先只记录",
                ),
            ],
        ),
        (
            "原油",
            vec![
                f(
                    "RULE_OIL",
                    "原油规则",
                    "choice",
                    onoff(),
                    "",
                    "",
                    "on = 做原油的规则（价格设为 0 的那条不做）；off = 原油一条都不做",
                ),
                f(
                    "RULE_OIL_SHARES",
                    "每场最多买多少份",
                    "number",
                    json!(["10", "20", "50", "100", "200", "500"]),
                    "份",
                    "",
                    "1～100000：原油一个 15 分钟场次最多买这么多份",
                ),
                f(
                    "RULE_OIL_OPEN_CENTS",
                    "开盘第一档：买跌不高于",
                    "number",
                    json!(["0", "45", "50", "55"]),
                    "¢",
                    "不做",
                    "纽约 18:00、周一至周四重新开盘的第一个 15 分钟（北京冬令时 07:00）：2026 年跌占 59%，50¢ 每份约赚 8¢",
                ),
                f(
                    "RULE_OIL_SHUT_CENTS",
                    "休市 4 档·按价差：开场前不高于",
                    "number",
                    json!(["0", "55", "60", "65"]),
                    "¢",
                    "开场前不买",
                    "纽约 17:00–17:45、周一至周四（北京冬令时 06:00–06:45）：休市时币安原油指数慢慢靠向永续合约，按币安 CLUSDT 标记价相对指数的溢价选涨跌，开场前“提前多少秒”起买，不高于这个价",
                ),
                f(
                    "RULE_OIL_SHUT_LIVE_CENTS",
                    "休市 4 档·按价差：盘中不高于",
                    "number",
                    json!(["0", "70", "80", "90"]),
                    "¢",
                    "盘中不买",
                    "开场后接着买（开场 3 秒后到结束前 15 秒）：按指数已经比起点走了多少、加上价差还会把它拉多远来算，预期领先到“盘中门槛”才买。第 1 分钟最高按开场前的价格",
                ),
                f(
                    "RULE_OIL_SHUT_BPS",
                    "休市 4 档·按价差：开场前门槛",
                    "number",
                    json!(["3", "5", "8", "10"]),
                    "基点",
                    "",
                    "0.5～100（1 基点 = 0.01%）：开场前，溢价减去中性点后 ≥ 这个数买涨、≤ 负这个数买跌，中间不买。越大越准、场次越少",
                ),
                f(
                    "RULE_OIL_SHUT_LIVE_BPS",
                    "休市 4 档·按价差：盘中门槛",
                    "number",
                    json!(["1.5", "2", "3", "5"]),
                    "基点",
                    "",
                    "0.5～100：开场后按指数已经走的加上价差还会拉的，预期领先 ≥ 这个数才买（要设了“盘中不高于”）。开场后指数自己走的一段比价差准：2026-05～12 的数据，开场后 1 分钟预期领先 ≥2 基点赢 84%（11 月以来 96%），开场前同样 2 基点只有 74%",
                ),
                f(
                    "RULE_OIL_SHUT_MID_BPS",
                    "休市 4 档·按价差：中性点",
                    "number",
                    json!(["-1", "0", "3.5"]),
                    "基点",
                    "",
                    "-50～50：溢价在这里时指数基本不动。2026 年 5–12 月的数据是 −1 左右；报告里那个账号像是用 +3.5",
                ),
                f(
                    "RULE_OIL_SHUT_FROM_S",
                    "休市 4 档·按价差：提前多少秒开始",
                    "number",
                    json!(["120", "300", "600"]),
                    "秒",
                    "",
                    "20～3600：开场前这么多秒起按价差买（到开场前 15 秒为止）",
                ),
                f(
                    "RULE_OIL_SHUT_1700_FROM_S",
                    "休市 4 档·第 1 场（纽约 17:00）：提前多少秒开始",
                    "number",
                    json!(["300", "480", "930"]),
                    "秒",
                    "",
                    "20～3600：北京冬令时 06:00（夏令时 05:00）这一场自己提前多少秒开始；空 = 和上面“提前多少秒开始”一样（/reset 设置名 回到空）。越早越容易先抢到卖单，但价差越早看越不准。\
                     2026 年 5–12 月这一场从前 5 / 8 / 15 分钟看起，方向对 74% / 73% / 72%（按币安指数算）",
                ),
                f(
                    "RULE_OIL_SHUT_1715_FROM_S",
                    "休市 4 档·第 2 场（纽约 17:15）：提前多少秒开始",
                    "number",
                    json!(["300", "480", "930"]),
                    "秒",
                    "",
                    "20～3600：北京冬令时 06:15（夏令时 05:15）这一场自己提前多少秒开始；空 = 和上面一样。\
                     2026 年 5–12 月这一场从前 5 / 8 / 15 分钟看起，方向对 81% / 77% / 66%（按币安指数算）",
                ),
                f(
                    "RULE_OIL_SHUT_1730_FROM_S",
                    "休市 4 档·第 3 场（纽约 17:30）：提前多少秒开始",
                    "number",
                    json!(["300", "480", "930"]),
                    "秒",
                    "",
                    "20～3600：北京冬令时 06:30（夏令时 05:30）这一场自己提前多少秒开始；空 = 和上面一样。\
                     2026 年 5–12 月这一场从前 5 / 8 / 15 分钟看起，方向对 75% / 75% / 67%（按币安指数算）",
                ),
                f(
                    "RULE_OIL_SHUT_1745_FROM_S",
                    "休市 4 档·第 4 场（纽约 17:45）：提前多少秒开始",
                    "number",
                    json!(["300", "480", "930"]),
                    "秒",
                    "",
                    "20～3600：北京冬令时 06:45（夏令时 05:45）这一场自己提前多少秒开始；空 = 和上面一样。\
                     2026 年 5–12 月这一场从前 5 / 8 / 15 分钟看起，方向对 67% / 66% / 58%（按币安指数算）",
                ),
                f(
                    "RULE_OIL_0045_CENTS",
                    "纽约 00:45：买跌不高于",
                    "number",
                    json!(["0", "45", "50", "52"]),
                    "¢",
                    "不做",
                    "纽约 00:45–01:00、周一至周五（北京冬令时 13:45）：跌占 62%；显著性刚到边，建议先只记录",
                ),
            ],
        ),
        (
            "额度与时段",
            vec![
                f(
                    "RULE_MAX_DAY_USD",
                    "每天最多花多少",
                    "number",
                    json!(["0", "50", "100", "200", "500", "1000"]),
                    "$",
                    "不限",
                    "黄金、原油合计，一天（北京时间）下单的金额（成交的按成交价、还没结果的按限价全额）到这个数就不再买",
                ),
                f(
                    "RULE_MAX_DAILY_LOSS_USD",
                    "今日亏损停机线",
                    "number",
                    json!(["0", "50", "100", "200", "500"]),
                    "$",
                    "不限",
                    "今天已结算的亏损到这个数就停止开新单；还没结算的仓位按全亏算——新单只买到“已结算盈亏 − 没结算的成本”不低于这条线为止（凌晨抢的几场早上才结算，只看已结算的话抢单时永远是 0）。明天自动恢复；在“现在”一栏点恢复会从当时的盈亏起再给一个额度",
                ),
                f(
                    "RULE_PAPER_RULES",
                    "只记录不下单的规则",
                    "text",
                    json!(["off", "gold_hedge", "gold_hedge,oil_shut"]),
                    "",
                    "",
                    "规则名，逗号分开（off = 没有）：这些规则照常看盘口、按当时的卖价记下会买多少，但不真下单，其他规则照常真买。新规则先这样跑几天，在复盘和抢单记录里看它的“只记录”结果再决定开不开。规则名：gold_shut 休市 4 档、gold_open 开盘第一档、gold_0515、gold_0500、gold_1645、gold_hedge 休市跌后买跌、oil_shut 原油休市 4 档、oil_0045、oil_open",
                ),
                f(
                    "RULE_INDEX_HOLD_S",
                    "按币安行情下单：同一个判断要连续几秒",
                    "number",
                    json!(["0", "2", "3", "5"]),
                    "秒",
                    "一出现就买",
                    "黄金、原油都管。0～60：原油按价差（开场前和盘中）、黄金盘中、休市跌后买跌，这些按币安每秒行情决定的单，要连续这么多秒都是同一个判断才下；中间断了、换了边，或两次判断隔了 2.5 秒以上，就重新计时。只有一秒的跳动（12-18 06:30 那种）不会触发；代价是比第一次过线晚这么多秒",
                ),
                f(
                    "RULE_FAST_HOURS",
                    "每秒检查时段（北京时间）",
                    "text",
                    json!(["off", "01:00-07:00", "00:00-07:00", "00:55-02:00", "00:00-24:00"]),
                    "",
                    "",
                    "写成 01:00-07:00（可写多段用逗号分开，结束早于开始 = 跨过半夜，off = 不做）：已发布的规则场次每秒看一次、每秒 REST 核对推送、预先签好单；开始前 1 分钟先准备好登录和授权",
                ),
                f(
                    "RULE_LEAD_MINUTES",
                    "对手提前多少分钟挂单",
                    "number",
                    json!(["0", "240", "300", "360"]),
                    "分钟",
                    "不按这个时刻",
                    "默认 300（5 小时）：有人在开场前这么久把单挂出来。每场在这个时刻的前 1 分钟到后 15 分钟每秒检查、预先签好单，前 10 秒到后 2 分钟每秒 3 次 REST 核对",
                ),
                f(
                    "RULE_PEERS",
                    "对比：看哪些账户",
                    "text",
                    json!(["off"]),
                    "",
                    "",
                    "给机器人发 /peers 时，和这些 Predict 账户的公开成交逐场对比（他们买哪边、什么时候买、均价、赢没赢）。写成 名字=0x账户地址，逗号分开，最多 10 个；off = 没有。只读，不影响下单",
                ),
                f(
                    "RULE_NOTIFY",
                    "成交和结算的通知",
                    "choice",
                    onoff(),
                    "",
                    "",
                    "on = 每张成交、每场结算都发 Telegram；off = 这些不发。告警（要你处理的事）不管开关都发",
                ),
                f(
                    "CME_CLOSED_DAYS",
                    "CME 全天休市的日子：另外加",
                    "text",
                    json!(["off"]),
                    "",
                    "",
                    "加在内置的日历上（内置的排到 2027-12-24），不会把内置的换掉。写成 2028-04-14，几天用逗号分开，一段写 2028-04-14..2028-04-17；内置的哪天其实不休市，前面加 - 去掉（-2027-12-24）；off = 不加。每次写全部要加的日子。这些天黄金、原油的规则场次不买",
                ),
                f(
                    "CME_EARLY_DAYS",
                    "CME 提前收市的日子：另外加",
                    "text",
                    json!(["off"]),
                    "",
                    "",
                    "写法和上一项一样：这一天纽约中午 12:00 起就算停盘，傍晚（北京第二天早上）的休市场次不买",
                ),
            ],
        ),
        (
            "预发单",
            vec![
                f(
                    "RULE_PRESEND_MS",
                    "每隔多久发一张",
                    "number",
                    json!(["0", "40", "50"]),
                    "ms",
                    "不开",
                    "对手挂单时刻后、卖单出现之前，每隔这么多毫秒发一张不高于规则价的市价买单（0 = 不开，或 20～1000）：没碰到卖单的 Predict 自己撤掉，不花钱。只在真实吃单时发",
                ),
                f(
                    "RULE_PRESEND_FROM_S",
                    "从第几秒开始发",
                    "number",
                    json!(["1", "1.5", "2"]),
                    "秒",
                    "",
                    "对手挂单时刻后第几秒开始发（0～60）",
                ),
                f(
                    "RULE_PRESEND_UNTIL_S",
                    "密集发到第几秒",
                    "number",
                    json!(["10.5", "15", "20", "25"]),
                    "秒",
                    "",
                    "按上面的间隔发到对手挂单时刻后第几秒（比开始的秒数大，最多 60）",
                ),
                f(
                    "RULE_PRESEND_PART",
                    "最多几张同时在路上",
                    "number",
                    json!(["5", "10", "15", "20"]),
                    "张",
                    "",
                    "1～20。“每张买多少份”是 0 时：每场份数平分成这么多份，每张买一份，一场不超过每场份数",
                ),
                f(
                    "RULE_PRESEND_SHARES",
                    "每张买多少份",
                    "number",
                    json!(["0", "100", "150", "300"]),
                    "份",
                    "每场份数平分",
                    "每张预发单买多少份（不超过每场份数）。设了以后，几张在路上的同时碰上一笔大卖单，一场会买超每场份数：最多超多少看下一项；看到卖单后发的单还是按每场份数",
                ),
                f(
                    "RULE_PRESEND_OVER_SHARES",
                    "一场最多超买多少份",
                    "number",
                    json!(["0", "50", "100", "150"]),
                    "份",
                    "不超买",
                    "只在设了“每张买多少份”时有用：在路上的预发单（按全部成交算）加上已买到的，最多比每场份数多这么多份。留空 = 和每场份数一样多（一场最多 2 倍）；0 = 一份都不超。这个数越小，最多亏的越少，平均抢到的也越少（在路上的少了）。同时在路上的张数 =（每场份数＋这个数）÷ 每张份数：想发得密，就把每张份数改小",
                ),
                f(
                    "RULE_PRESEND_TAIL_S",
                    "之后稀疏地发到第几秒",
                    "number",
                    json!(["0", "30", "60", "120"]),
                    "秒",
                    "不发",
                    "密集的发完后接着稀疏地发，到对手挂单时刻后第几秒（0 = 不发，或比“密集发到第几秒”大，最多 900）：对手哪天挂得晚，也有一张单已经等在减速带里",
                ),
                f(
                    "RULE_PRESEND_TAIL_MS",
                    "稀疏段每隔多久一张",
                    "number",
                    json!(["100", "150", "200", "250"]),
                    "ms",
                    "",
                    "20～5000。不超过减速带的 250 ms，就一直有一张单在等",
                ),
                f(
                    "RULE_PRESEND_TAIL_SHARES",
                    "稀疏段每张买多少份",
                    "number",
                    json!(["0", "150", "300", "500"]),
                    "份",
                    "和密集段一样",
                    "稀疏段每张预发单买多少份（不超过每场份数）；在路上的合计还是不超过密集段的上限",
                ),
            ],
        ),
        (
            "美股",
            vec![
                f(
                    "RULE_STOCK",
                    "美股 15 分钟：开关",
                    "choice",
                    json!([["off", "不做"], ["paper", "只记录（按当时盘口记下会买多少，不下单）"], ["on", "真买"]]),
                    "",
                    "",
                    "12 只美股和 ETF 的 15 分钟涨跌：币安的永续价先动、结算用的指数过十几分钟才跟上，所以开场前永续比指数高得多就买涨、低得多就买跌，中间的不买；开场前 6.64 秒按盘口整笔买，买不满就不买。币安存档 7～12 月盘前盘后的信号方向对 62%（53¢ 买要对 53.9% 才不亏），但 53¢ 以内买不买得到没有历史可查，先只记录看一两周",
                ),
                f(
                    "RULE_STOCK_SYMBOLS",
                    "美股：做哪几只",
                    "text",
                    json!(["all", "AVGO,TSM", "AVGO,TSM,NVDA,MU"]),
                    "",
                    "",
                    "股票代码，逗号分开（all = 全部 12 只）：AMZN、AVGO、GOOGL、META、MSFT、MU、NVDA、QQQ、SNDK、SPCX、SPY、TSM",
                ),
                f(
                    "RULE_STOCK_HOURS",
                    "美股：做哪些时段",
                    "text",
                    json!(["pre,post", "pre", "post", "all"]),
                    "",
                    "",
                    "逗号分开：pre 盘前（纽约 04:00–09:30，北京冬令时 17:00–22:30）、regular 正盘、post 盘后（纽约 16:00–20:00，北京 05:00–09:00）、night 夜盘，all = 全部。指数跟得慢的是盘前和盘后；正盘、夜盘的命中率不稳定。纽约交易所放假那天、提前收市之后都不做",
                ),
                f(
                    "RULE_STOCK_JUDGE",
                    "美股：怎么判断",
                    "choice",
                    json!([["gap", "开场前 8 秒的真实缺口"], ["ds", "原来的 D / S"]]),
                    "",
                    "",
                    "gap：开场前 8 秒永续最后一笔成交比那一刻的指数高（低）多少，减去平时的差，再和这只股票近 4 小时每 15 分钟一般动多少比。ds：最早那份研究的算法，不看指数在最后一分钟自己走了多少。7～12 月盘前盘后，gap 的方向对 62%，ds 对 59%",
                ),
                f(
                    "RULE_STOCK_GAP",
                    "美股：缺口要到波动的几倍",
                    "number",
                    json!(["0.4", "0.5", "0.6"]),
                    "倍",
                    "",
                    "0.1～10（gap 判断用）：缺口 ÷ 近来 15 分钟的一般波动。调高更准、场次更少：0.4 倍每天约 50～60 场，0.5 倍约 30～45 场，0.6 倍约 20～35 场",
                ),
                f(
                    "RULE_STOCK_GAP_BPS",
                    "美股：缺口至少",
                    "number",
                    json!(["4", "5", "7.5"]),
                    "基点",
                    "",
                    "0～100（gap 判断用）：缺口还要至少这么多基点（1 基点 = 0.01%）。不到 5 基点的信号只对约 56%",
                ),
                f(
                    "RULE_STOCK_CENTS",
                    "美股：最高买价",
                    "number",
                    json!(["50", "53", "55"]),
                    "¢",
                    "",
                    "1～95：盘口上这个价以内的卖单够整笔才买（超过这个价的档不吃）。研究里对方签 53¢ 或 55¢，成交均价约 52.9¢",
                ),
                f(
                    "RULE_STOCK_SHARES",
                    "美股：每场买多少份",
                    "number",
                    json!(["25", "50", "112"]),
                    "份",
                    "",
                    "1～100000：整笔买这么多，盘口不够就这一场不买。研究建议先 25 份，对照 112 份",
                ),
                f(
                    "RULE_STOCK_MOST_USD",
                    "美股：同一时刻合计最多花",
                    "number",
                    json!(["0", "40", "80"]),
                    "$",
                    "",
                    "0 = 不设。12 只在同一时刻开场，信号常常一起出、一起对或一起错：都买时 25 份 × 53¢ × 12 只约 $159。到了上限，后面几只这一场不买",
                ),
                f(
                    "RULE_STOCK_SIDES",
                    "美股：买哪边",
                    "choice",
                    json!([["both", "涨跌都买"], ["up", "只买涨"], ["down", "只买跌"]]),
                    "",
                    "",
                    "另一边的信号照样记下来（看它对不对），只是不买。7～12 月盘前盘后的信号，买涨对 64%、买跌对 61%，两边都能做",
                ),
                f(
                    "RULE_STOCK_D_BPS",
                    "美股：D 门槛",
                    "number",
                    json!(["7.5", "8", "10"]),
                    "基点",
                    "",
                    "0.5～100（ds 判断用）：开场前 60 秒的偏离 D 要到这么多（买跌是负这么多）",
                ),
                f(
                    "RULE_STOCK_S_BPS",
                    "美股：S 门槛",
                    "number",
                    json!(["9", "10", "12"]),
                    "基点",
                    "",
                    "0～100（ds 判断用）：开场前 8 秒的 S（D 加上之后永续的变化）要到这么多（买跌是负这么多）",
                ),
                f(
                    "RULE_STOCK_AT_MS",
                    "美股：开场前多少毫秒买",
                    "number",
                    json!(["6640", "7000", "7500"]),
                    "ms",
                    "",
                    "6100～7700：这一刻看盘口、下单，只看一次、不追（信号在开场前 7.8 秒读，开场前 6 秒起不再发单）。研究里对方的单在开场前 6.6～6.7 秒上链",
                ),
            ],
        ),
    ]
}

/// A setting's number as the settings file would write it: whole ones without a point, the others as short as reads back
/// the same.
fn num(v: f64) -> String {
    format!("{v}")
}

pub fn field(key: &str) -> Option<Field> {
    groups().into_iter().flat_map(|(_, fs)| fs).find(|f| f.key == key)
}

/// Whether the service reads a setting of this name at all: the control page's, or the settings file's alone.
pub fn known(name: &str) -> bool {
    crate::config::FILE_SETTINGS.contains(&name) || field(name).is_some()
}

/// The known name nearest a misspelt one — a third of its letters off at the most —, None: none is near.
pub fn nearest(name: &str) -> Option<&'static str> {
    // (Levenshtein's distance: letters put in, left out or changed)
    let distance = |a: &str, b: &str| {
        let (a, b) = (a.as_bytes(), b.as_bytes());
        let mut row: Vec<usize> = (0..=b.len()).collect();
        for (i, x) in a.iter().enumerate() {
            let mut above_left = std::mem::replace(&mut row[0], i + 1);
            for (j, y) in b.iter().enumerate() {
                let best = (above_left + usize::from(x != y)).min(row[j] + 1).min(row[j + 1] + 1);
                above_left = std::mem::replace(&mut row[j + 1], best);
            }
        }
        row[b.len()]
    };
    let name = name.to_uppercase();
    let fields = groups().into_iter().flat_map(|(_, fs)| fs).map(|f| f.key);
    let (off, best) = crate::config::FILE_SETTINGS.into_iter().chain(fields).map(|k| (distance(&name, k), k)).min()?;
    (off <= name.len() / 3).then_some(best)
}

/// A misspelt name in words: what it is not, and what it may have been meant to be.
pub fn unknown_text(name: &str) -> String {
    match nearest(name) {
        Some(near) => format!("没有 {name} 这个设置（是不是 {near}？）"),
        None => format!("没有 {name} 这个设置（全部设置见 ruletaker.env.example 和 README）"),
    }
}

/// What a settings file's values come to once the service has laid the control page's and the bot's over them (``saved``;
/// ``saved_mode``: the mode they switched to): a line for each name in the file the service does not know, and for each value
/// another one stands over — of ``only`` one setting, or of all. The bool: whether anything asked for is not in force.
pub fn file_report(file: &Env, saved: &Saved, saved_mode: &str, only: Option<&str>) -> (bool, Vec<String>) {
    let asked = |name: &str| only.is_none_or(|o| o == name);
    let mut lines = vec![];
    // (the names of this service's settings alone: whatever else a file holds is not its business)
    // (ADMIN_ too: ADMIN_USER_ID misspelt left the bot answering nobody, with not a word of it here)
    let ours = ["RULE_", "PREDICT_", "TELEGRAM_", "ADMIN_", "STATUS_", "BINANCE_", "CME_", "BSC_", "LIVE_", "STATE_", "LOG_"];
    let mut names: Vec<&String> = file.keys().filter(|n| ours.iter().any(|p| n.starts_with(p))).collect();
    names.sort();
    for name in names {
        if asked(name) && !known(name) {
            lines.push(format!("⚠️ {}：写了也不起作用", unknown_text(name)));
        }
    }
    let file_mode = file.get("RULE_TAKER").map(|v| v.trim().to_lowercase()).filter(|v| !v.is_empty()).unwrap_or("off".into());
    let mode = if crate::taker::mode_rank(saved_mode) < crate::taker::mode_rank(&file_mode) && !saved_mode.is_empty() {
        saved_mode.to_string()
    } else {
        file_mode.clone()
    };
    if asked("RULE_TAKER") && mode != file_mode {
        lines.push(format!(
            "⚠️ RULE_TAKER：设置文件写的是 {file_mode}，实际是 {mode}（机器人或网页调过模式）；要恢复，给机器人发 /mode {file_mode}"
        ));
    }
    let rules = |k: &str| crate::config::rule_name(k) && k != "RULE_TAKER";
    let base: Env = file.iter().filter(|(k, _)| rules(k)).map(|(k, v)| (k.clone(), v.clone())).collect();
    if let (Ok((settings, cap, kept, _)), Ok((own, own_cap))) = (settle_saved(&base, saved, &mode), build(&base, &Saved::new(), &mode)) {
        let (now, alone) = (current(&settings, cap), current(&own, own_cap));
        for key in kept.keys().filter(|k| asked(k)) {
            let (Some(is), Some(was)) = (now.get(key), alone.get(key)) else { continue };
            if is != was {
                let say = |v: &String| if v.is_empty() { "（空）".to_string() } else { v.clone() };
                lines.push(format!(
                    "⚠️ {}（{key}）：设置文件的值是 {}，实际用的是 {}（机器人或网页存过，它优先）；要用文件的值，给机器人发 /reset {key}",
                    label(key),
                    say(was),
                    say(is)
                ));
            }
        }
    }
    (!lines.is_empty(), lines)
}

/// A saved value as a receipt says it: what it means at 0 where that is not plain, and what was in force before.
pub fn receipt(key: &str, new: &str, old: Option<&String>) -> String {
    let zero = field(key).map(|f| f.zero).filter(|z| !z.is_empty() && new == "0").map(|z| format!("（{z}）")).unwrap_or_default();
    let say = |v: &str| if v.is_empty() { "（空）".to_string() } else { v.to_string() };
    let before = match old {
        Some(old) if old != new => format!("（原来 {}）", say(old)),
        _ => String::new(),
    };
    format!("{}＝{}{zero}{before}", label(key), say(new))
}

pub fn label(key: &str) -> String {
    field(key).map(|f| f.label.to_string()).unwrap_or_else(|| key.to_string())
}

pub type Saved = IndexMap<String, String>;

/// The submitted values as the settings file would write them (strings, trimmed); a key that is not here is refused.
pub fn clean(values: &serde_json::Map<String, Value>) -> Result<Saved, String> {
    let mut out = Saved::new();
    for (key, value) in values {
        let Some(fd) = field(key) else { return Err(format!("{key} 不能在控制台里改")) };
        let text = match value {
            Value::Null => String::new(),
            Value::String(s) => s.trim().to_string(),
            other => crate::util::py_str(other).trim().to_string(),
        };
        if fd.kind == "choice" {
            let options: Vec<String> = fd
                .presets
                .as_array()
                .map(|a| a.iter().filter_map(|o| o[0].as_str().map(String::from)).collect())
                .unwrap_or_default();
            if !options.contains(&text.to_lowercase()) {
                return Err(format!("{} 只能是 {}", fd.label, options.join(" / ")));
            }
            out.insert(key.clone(), text.to_lowercase());
        } else {
            out.insert(key.clone(), text);
        }
    }
    Ok(out)
}

/// The rule settings and the day's loss cap with the saved values over the settings file's; an error when they do not parse.
pub fn build(base: &Env, saved: &Saved, mode: &str) -> Result<(RuleSettings, f64), String> {
    let mut merged = base.clone();
    for (k, v) in saved {
        merged.insert(k.clone(), v.clone());
    }
    let settings = RuleSettings::parse(&merged, Some(mode))?;
    let cap = bounded(&merged, "RULE_MAX_DAILY_LOSS_USD", 0.0, 0.0, 1_000_000.0, false)?;
    Ok((settings, cap))
}

/// What a change of the settings lets the taker risk more than now, in words — [] for one that only tightens, or changes
/// nothing of the kind: a day's limit raised or taken away, a rule put on real orders, a higher price, more shares a window, a
/// weaker signal enough. What a tapped button, or a click on the page, asks a "yes" for (one that tightens is in force at once).
/// Judged on the settings themselves, before and after (each with its daily loss stop): never on the text of a value.
pub fn loosened(before: (&RuleSettings, f64), after: (&RuleSettings, f64)) -> Vec<String> {
    let ((b, b_cap), (a, a_cap)) = (before, after);
    let mut out: Vec<String> = vec![];
    let mut say = |line: String| {
        if !out.contains(&line) {
            out.push(line);
        }
    };
    for (name, was, now) in [("每天最多花", b.max_day_usd, a.max_day_usd), ("今日亏损停机线", b_cap, a_cap)] {
        if was > 0.0 && now <= 0.0 {
            say(format!("{name}：${} → 不限", g(was)));
        } else if was > 0.0 && now > was {
            say(format!("{name}：${} → ${}", g(was), g(now)));
        }
    }
    let real = |s: &RuleSettings, r: &Rule| s.on(r.market) && !s.paper_rule(r.key);
    // (a rule's prices before its windows: one, or 黄金休市 4 档's four)
    let prices = |s: &RuleSettings, r: &Rule| -> Vec<i64> {
        if !real(s, r) {
            return vec![0; if r.key == "gold_shut" { 4 } else { 1 }];
        }
        if r.key != "gold_shut" {
            return vec![s.price(r.key)];
        }
        s.shut_each.iter().map(|own| own.unwrap_or_else(|| s.price(r.key))).collect()
    };
    let raised = |was: i64, now: i64| if was == 0 { format!("开始真买，最高 {now}¢") } else { format!("最高 {was}¢ → {now}¢") };
    for rule in RULES.iter().filter(|r| !r.stock()) {
        let pairs: Vec<(i64, i64)> = prices(b, rule).into_iter().zip(prices(a, rule)).collect();
        if pairs.iter().all(|p| *p == pairs[0]) {
            let (was, now) = pairs[0];
            if now > was {
                say(format!("{}：{}", rule.name, raised(was, now)));
            }
        } else {
            for (slot, (was, now)) in pairs.iter().enumerate().filter(|(_, (was, now))| now > was) {
                say(format!("{}第 {} 场：{}", rule.name, slot + 1, raised(*was, *now)));
            }
        }
        let live = |s: &RuleSettings| if real(s, rule) { live_price_of(s, rule) } else { 0 };
        if live(a) > live(b) {
            say(format!("{}{}：{}", rule.name, if rule.opening() { "" } else { "盘中" }, raised(live(b), live(a))));
        }
        if rule.opening() && live(a) > 0 && live(b) > 0 && a.opening.bps < b.opening.bps {
            say(format!("{}的门槛降低：{} → {} 基点", rule.name, g(b.opening.bps), g(a.opening.bps)));
        }
        // (its shares: what a window may come to at the most, the pre-sent orders' overbuying with them)
        let bought = |s: &RuleSettings| prices(s, rule).iter().any(|c| *c > 0) || live(s) > 0;
        let blind = !rule.follow && rule.suffix().is_empty();
        let most = |s: &RuleSettings| if blind { s.window_most(s.shares_for(rule)) } else { s.shares_for(rule) };
        if bought(b) && bought(a) && most(a) > most(b) {
            let who = if rule.suffix().is_empty() { market_name(rule.market) } else { rule.name };
            say(format!("{who}一场最多可能买到：{} → {} 份", most(b), most(a)));
        }
        if rule.follow && bought(a) {
            let (was, now) = (&b.follow, &a.follow);
            for (what, was, now) in [("开场前", was.bps, now.bps), ("盘中", was.live_bps, now.live_bps)] {
                if now < was {
                    say(format!("{}{what}的门槛降低：{} → {} 基点", rule.name, g(was), g(now)));
                }
            }
            // (how early each of its four windows begins: one line when all four moved alike, else each window's that begins earlier)
            let froms: Vec<(f64, f64)> = was.from_all().into_iter().zip(now.from_all()).collect();
            if froms.iter().all(|p| *p == froms[0]) {
                if froms[0].1 > froms[0].0 {
                    say(format!("{}提早开始买：开场前 {} → {} 秒", rule.name, g(froms[0].0), g(froms[0].1)));
                }
            } else {
                for (slot, (was, now)) in froms.iter().enumerate().filter(|(_, (was, now))| now > was) {
                    say(format!("{}第 {} 场提早开始买：开场前 {} → {} 秒", rule.name, slot + 1, g(*was), g(*now)));
                }
            }
            if now.mid_bps != was.mid_bps {
                say(format!("{}的中性点改了（会改变选涨还是选跌）：{} → {} 基点", rule.name, g(was.mid_bps), g(now.mid_bps)));
            }
        }
        if rule.market == "gold" && rule.suffix().is_empty() && live(a) > 0 {
            let (was, now) = (&b.gold_live, &a.gold_live);
            if was.by_premium() && !now.by_premium() {
                say("黄金盘中改回按“指数领先”判断（买得更多，准的比例低一些）".into());
            } else if now.by_premium() && was.by_premium() && now.bps < was.bps {
                say(format!("黄金盘中的门槛降低：{} → {} 基点", g(was.bps), g(now.bps)));
            }
            if now.by_premium() && was.by_premium() && now.mid_bps != was.mid_bps {
                say(format!("黄金盘中的中性点改了：{} → {} 基点", g(was.mid_bps), g(now.mid_bps)));
            }
        }
    }
    // (a holiday taken off the calendar: that evening's windows are bought again, on an index that stands still)
    let off = |was: &crate::clock::CmeDays, now: &[&crate::clock::CmeDays]| -> Vec<String> {
        was.days.iter().filter(|d| !now.iter().any(|n| n.days.contains(d))).map(|d| d.to_string()).collect()
    };
    for (what, gone) in [("全天休市", off(&b.cme_closed, &[&a.cme_closed])), ("提前收市", off(&b.cme_early, &[&a.cme_early, &a.cme_closed]))] {
        if !gone.is_empty() {
            say(format!("这些天不再当 CME {what}，照常下单：{}", gone.join("、")));
        }
    }
    if a.index_hold_s < b.index_hold_s {
        say(format!("信号要保持的时间缩短：{} → {} 秒", g(b.index_hold_s), g(a.index_hold_s)));
    }
    // (sent around the makers' moment: with RULE_LEAD_MINUTES 0 there is none, whatever RULE_PRESEND_MS says)
    let blind = |s: &RuleSettings| s.presend.ms > 0.0 && s.lead_minutes > 0;
    if blind(a) && !blind(b) {
        say("打开预发单（卖单出现之前就发市价买单）".into());
    }
    if a.stock.mode == "on" {
        let (was, now) = (&b.stock, &a.stock);
        if was.mode != "on" {
            say(format!("美股规则开始真买：最高 {}¢，每场 {} 份", now.cents, now.shares));
        } else {
            if now.cents > was.cents {
                say(format!("美股：最高 {}¢ → {}¢", was.cents, now.cents));
            }
            if now.shares > was.shares {
                say(format!("美股每场：{} → {} 份", was.shares, now.shares));
            }
            if was.most_usd > 0.0 && now.most_usd <= 0.0 {
                say(format!("美股同一时刻合计：${} → 不限", g(was.most_usd)));
            } else if was.most_usd > 0.0 && now.most_usd > was.most_usd {
                say(format!("美股同一时刻合计：${} → ${}", g(was.most_usd), g(now.most_usd)));
            }
            // (a symbol added, or one recorded only until now: RULE_PAPER_RULES)
            let bought = |s: &RuleSettings, r: &Rule| s.stock.has(r.card.coin) && real(s, r);
            let more: Vec<&str> =
                RULES.iter().filter(|r| r.stock() && bought(a, r) && !bought(b, r)).map(|r| r.card.coin).collect();
            if !more.is_empty() {
                say(format!("美股多做（真买）：{}", more.join("、")));
            }
            if was.sides != "both" && now.sides != was.sides {
                say("美股买的方向改了".into());
            }
            if now.hours.iter().zip(was.hours).any(|(now, was)| *now && !was) {
                say(format!("美股多做一些时段：{} → {}", was.hours_text(), now.hours_text()));
            }
            // (one judge's thresholds against the same judge's: the other's mean nothing meanwhile)
            if now.gap != was.gap {
                say(format!("美股换了判断方式：{}", now.judge_text()));
            }
            let mut lower = |what: &str, was: f64, now: f64, unit: &str| {
                if now < was {
                    say(format!("美股{what}的门槛降低：{} → {} {unit}", g(was), g(now)));
                }
            };
            if now.gap && was.gap {
                lower("缺口", was.gap_times, now.gap_times, "倍波动");
                lower("缺口", was.gap_bps, now.gap_bps, "基点");
            } else if !now.gap && !was.gap {
                lower(" D ", was.d_bps, now.d_bps, "基点");
                lower(" S ", was.s_bps, now.s_bps, "基点");
            }
        }
    }
    out
}

/// At a start: the saved values that still parse over this settings file (it may have changed since); the others dropped one by
/// one, named in the list returned.
pub fn settle_saved(base: &Env, saved: &Saved, mode: &str) -> Result<(RuleSettings, f64, Saved, Vec<String>), String> {
    let mut keep = saved.clone();
    let mut dropped = vec![];
    loop {
        match build(base, &keep, mode) {
            Ok((settings, cap)) => return Ok((settings, cap, keep, dropped)),
            Err(error) => {
                if keep.is_empty() {
                    return Err(error); // (the settings file itself does not parse)
                }
                let bad = keep.iter().find(|(k, v)| {
                    let mut one = Saved::new();
                    one.insert((*k).clone(), (*v).clone());
                    build(base, &one, mode).is_err()
                });
                match bad.map(|(k, _)| k.clone()) {
                    Some(k) => {
                        dropped.push(k.clone());
                        keep.shift_remove(&k);
                    }
                    None => {
                        dropped.extend(keep.keys().cloned()); // (together they fail, each alone parses: all dropped)
                        keep.clear();
                    }
                }
            }
        }
    }
}

/// Every field's value in force, written as the settings file would.
pub fn current(settings: &RuleSettings, cap: f64) -> IndexMap<String, String> {
    let mut out = IndexMap::new();
    for (key, name) in RULE_SETTING_KEYS {
        out.insert(name.to_string(), settings.price(key).to_string());
    }
    for (key, name) in RULE_LIVE_KEYS {
        out.insert(name.to_string(), settings.live_price(key).to_string());
    }
    for (own, name) in settings.shut_each.iter().zip(crate::config::SHUT_EACH_KEYS) {
        out.insert(name.to_string(), own.map(|c| c.to_string()).unwrap_or_default());
    }
    out.insert("RULE_GOLD".into(), if settings.on("gold") { "on" } else { "off" }.into());
    out.insert("RULE_OIL".into(), if settings.on("oil") { "on" } else { "off" }.into());
    out.insert("RULE_GOLD_SHARES".into(), settings.shares_of("gold").to_string());
    out.insert("RULE_GOLD_HEDGE_SHARES".into(), settings.hedge_shares.to_string());
    let o = &settings.opening;
    out.insert("RULE_GOLD_START".into(), o.mode.clone());
    out.insert("RULE_GOLD_START_CENTS".into(), o.cents.to_string());
    out.insert("RULE_GOLD_START_BPS".into(), num(o.bps));
    out.insert("RULE_GOLD_START_SHARES".into(), o.shares.to_string());
    out.insert("RULE_PAPER_RULES".into(), if settings.paper_rules.is_empty() { "off".into() } else { settings.paper_rules.join(",") });
    out.insert("RULE_OIL_SHARES".into(), settings.shares_of("oil").to_string());
    out.insert("RULE_MAX_DAY_USD".into(), g(settings.max_day_usd));
    out.insert("RULE_MAX_DAILY_LOSS_USD".into(), g(cap));
    out.insert("RULE_FAST_HOURS".into(), day_spans_text(&settings.fast));
    out.insert("RULE_LEAD_MINUTES".into(), settings.lead_minutes.to_string());
    let peers: Vec<String> = settings.peers.iter().map(|(name, address)| format!("{name}={address}")).collect();
    out.insert("RULE_PEERS".into(), if peers.is_empty() { "off".into() } else { peers.join(",") });
    out.insert("RULE_NOTIFY".into(), if settings.notify { "on" } else { "off" }.into());
    for (name, days) in [("CME_CLOSED_DAYS", &settings.cme_closed), ("CME_EARLY_DAYS", &settings.cme_early)] {
        out.insert(name.into(), if days.given.is_empty() { "off".into() } else { days.given.clone() });
    }
    let gl = &settings.gold_live;
    out.insert("RULE_GOLD_LIVE_JUDGE".into(), gl.judge.clone());
    out.insert("RULE_GOLD_LIVE_BPS".into(), num(gl.bps));
    out.insert("RULE_GOLD_LIVE_MID_BPS".into(), num(gl.mid_bps));
    let f = &settings.follow;
    out.insert("RULE_OIL_SHUT_BPS".into(), num(f.bps));
    out.insert("RULE_OIL_SHUT_LIVE_BPS".into(), num(f.live_bps));
    out.insert("RULE_OIL_SHUT_MID_BPS".into(), num(f.mid_bps));
    out.insert("RULE_OIL_SHUT_FROM_S".into(), num(f.from_s));
    for (own, name) in f.from_each.iter().zip(crate::config::FOLLOW_FROM_KEYS) {
        out.insert(name.to_string(), own.map(num).unwrap_or_default());
    }
    out.insert("RULE_INDEX_HOLD_S".into(), num(settings.index_hold_s));
    let st = &settings.stock;
    out.insert("RULE_STOCK".into(), st.mode.clone());
    out.insert(
        "RULE_STOCK_SYMBOLS".into(),
        if st.symbols.len() == crate::rules::STOCK_SYMBOLS.len() { "all".into() } else { st.symbols.join(",") },
    );
    out.insert("RULE_STOCK_CENTS".into(), st.cents.to_string());
    out.insert("RULE_STOCK_SHARES".into(), st.shares.to_string());
    out.insert("RULE_STOCK_MOST_USD".into(), num(st.most_usd));
    out.insert("RULE_STOCK_SIDES".into(), st.sides.clone());
    out.insert("RULE_STOCK_HOURS".into(), st.hours_key());
    out.insert("RULE_STOCK_JUDGE".into(), if st.gap { "gap" } else { "ds" }.into());
    out.insert("RULE_STOCK_GAP".into(), num(st.gap_times));
    out.insert("RULE_STOCK_GAP_BPS".into(), num(st.gap_bps));
    out.insert("RULE_STOCK_D_BPS".into(), num(st.d_bps));
    out.insert("RULE_STOCK_S_BPS".into(), num(st.s_bps));
    out.insert("RULE_STOCK_AT_MS".into(), st.at_ms.to_string());
    let p = &settings.presend;
    out.insert("RULE_PRESEND_MS".into(), num(p.ms));
    out.insert("RULE_PRESEND_FROM_S".into(), num(p.from_s));
    out.insert("RULE_PRESEND_UNTIL_S".into(), num(p.until_s));
    out.insert("RULE_PRESEND_PART".into(), p.part.to_string());
    out.insert("RULE_PRESEND_SHARES".into(), p.shares.to_string());
    out.insert("RULE_PRESEND_OVER_SHARES".into(), p.over.map(|n| n.to_string()).unwrap_or_default());
    out.insert("RULE_PRESEND_TAIL_S".into(), num(p.tail_s));
    out.insert("RULE_PRESEND_TAIL_MS".into(), num(p.tail_ms));
    out.insert("RULE_PRESEND_TAIL_SHARES".into(), p.tail_shares.to_string());
    out
}

/// The page's settings: each group's fields, with the value in force and whether it is the page's or the settings file's.
pub fn view(settings: &RuleSettings, cap: f64, saved: &Saved) -> Value {
    let now = current(settings, cap);
    Value::Array(
        groups()
            .into_iter()
            .map(|(name, fields)| {
                json!({"group": name, "fields": fields.into_iter().map(|fd| json!({
                    "key": fd.key, "label": fd.label, "kind": fd.kind, "presets": fd.presets, "unit": fd.unit, "zero": fd.zero,
                    "help": fd.help, "value": now.get(fd.key).cloned().unwrap_or_default(), "saved": saved.contains_key(fd.key),
                })).collect::<Vec<_>>()})
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> Env {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn saved_values() {
        let base = env(&[("RULE_GOLD_SHARES", "50")]);
        let mut saved = Saved::new();
        saved.insert("RULE_GOLD_SHUT_CENTS".into(), "60".into());
        saved.insert("RULE_OIL_SHARES".into(), "0".into()); // (not 1～100000: dropped)
        let (s, cap, keep, dropped) = settle_saved(&base, &saved, "paper").unwrap();
        assert_eq!(s.price("gold_shut"), 60);
        assert_eq!(cap, 0.0);
        assert_eq!(dropped, vec!["RULE_OIL_SHARES".to_string()]);
        assert!(keep.contains_key("RULE_GOLD_SHUT_CENTS"));
        let mut v = serde_json::Map::new();
        v.insert("RULE_GOLD".into(), json!("ON"));
        assert_eq!(clean(&v).unwrap()["RULE_GOLD"], "on");
        v.insert("PREDICT_PRIVATE_KEY".into(), json!("x"));
        assert!(clean(&v).is_err());
        let cur = current(&s, 0.0);
        assert_eq!(cur["RULE_FAST_HOURS"], "01:00-07:00");
        assert_eq!(cur["RULE_MAX_DAY_USD"], "0");
        assert_eq!(view(&s, 0.0, &keep).as_array().unwrap().len(), 5);
        // the pre-sent orders' settings: written as the settings file would, each read back the same
        let p = env(&[
            ("RULE_PRESEND_MS", "33.5"),
            ("RULE_PRESEND_FROM_S", "2.0004"),
            ("RULE_PRESEND_UNTIL_S", "12"),
            ("RULE_PRESEND_PART", "10"),
            ("RULE_PRESEND_SHARES", "150"),
            ("RULE_PRESEND_OVER_SHARES", "100"),
            ("RULE_PRESEND_TAIL_S", "60"),
            ("RULE_PRESEND_TAIL_MS", "150"),
            ("RULE_PRESEND_TAIL_SHARES", "300"),
        ]);
        let s = RuleSettings::parse(&p, Some("on")).unwrap();
        let cur = current(&s, 0.0);
        for (k, v) in &p {
            assert_eq!(&cur[k.as_str()], v, "{k}");
        }
        let back: Env = cur.into_iter().collect();
        assert_eq!(RuleSettings::parse(&back, Some("on")).unwrap(), s);
        assert_eq!(current(&RuleSettings::default(), 0.0)["RULE_PRESEND_MS"], "0");
        // every field of the page has its value in force
        let cur = current(&s, 0.0);
        assert!(groups().iter().flat_map(|(_, fs)| fs).all(|fd| cur.contains_key(fd.key)));
    }
}
