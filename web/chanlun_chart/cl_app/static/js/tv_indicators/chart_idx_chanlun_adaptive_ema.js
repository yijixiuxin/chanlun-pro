var TvIdxChanlunAdaptiveEMA = (function () {
  // 三组均线交叉对：快线-中线、快线-慢线、中线-慢线
  const CROSS_PAIRS = [
    { id: "short_mid", a: "short", b: "mid" },
    { id: "short_long", a: "short", b: "long" },
    { id: "mid_long", a: "mid", b: "long" },
  ];

  // 待确认的三个交叉点，按压力/支撑方向分开保存，避免上下穿点混用
  function emptyPending() {
    return { resistance: {}, support: {} };
  }

  function copyPending(pending) {
    return {
      resistance: { ...pending.resistance },
      support: { ...pending.support },
    };
  }

  // 只复制已完成区域的类型与上下沿，供同一根 K 线重复计算时回滚
  function copyRegion(region) {
    return region
      ? { type: region.type, high: region.high, low: region.low }
      : null;
  }

  return {
    idx: function (PineJS) {
      return {
        name: "缠论自适应EMA",
        metainfo: {
          _metainfoVersion: 53,
          id: "CustomIndicatorsChanlunAdaptiveEMA@tv-basicstudies-1",
          description: "缠论自适应EMA",
          shortDescription: "缠论自适应EMA",
          is_price_study: true,
          isCustomIndicator: true,
          plots: [
            {
              id: "plot_ema_short",
              type: "line",
            },
            {
              id: "plot_ema_long",
              type: "line",
            },
            {
              id: "plot_ema_mid",
              type: "line",
            },
            // 压力/支撑区域直接作为指标自身的 plot 输出，不再由图表外部创建图形
            {
              id: "plot_resistance_high",
              type: "line",
            },
            {
              id: "plot_resistance_low",
              type: "line",
            },
            {
              id: "plot_support_high",
              type: "line",
            },
            {
              id: "plot_support_low",
              type: "line",
            },
          ],
          defaults: {
            palettes: {},
            styles: {
              plot_ema_short: {
                linestyle: 0,
                linewidth: 3,
                plottype: 0,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#FF9500",
              },
              plot_ema_long: {
                linestyle: 0,
                linewidth: 4,
                plottype: 0,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#D500F9",
              },
              plot_ema_mid: {
                linestyle: 0,
                linewidth: 2,
                plottype: 0,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#00BFFF",
              },
              // 四条边界使用阶梯线：区域存续期间保持水平，区域切换时才垂直过渡
              plot_resistance_high: {
                linestyle: 0,
                linewidth: 2,
                plottype: 9,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#F23645",
              },
              plot_resistance_low: {
                linestyle: 0,
                linewidth: 2,
                plottype: 9,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#F23645",
              },
              plot_support_high: {
                linestyle: 0,
                linewidth: 2,
                plottype: 9,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#089981",
              },
              plot_support_low: {
                linestyle: 0,
                linewidth: 2,
                plottype: 9,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#089981",
              },
            },
            inputs: {
              ema_short: 0,
              ema_long: 0,
              short_min: 15,
              short_max: 40,
              long_min: 30,
              long_max: 200,
              min_ratio: 1.5,
              show_cross_region: false,
            },
          },
          styles: {
            plot_ema_short: {
              title: "短EMA",
              histogramBase: 0,
            },
            plot_ema_long: {
              title: "长EMA",
              histogramBase: 0,
            },
            plot_ema_mid: {
              title: "中EMA",
              histogramBase: 0,
            },
            plot_resistance_high: {
              title: "压力上沿",
              histogramBase: 0,
            },
            plot_resistance_low: {
              title: "压力下沿",
              histogramBase: 0,
            },
            plot_support_high: {
              title: "支撑上沿",
              histogramBase: 0,
            },
            plot_support_low: {
              title: "支撑下沿",
              histogramBase: 0,
            },
          },
          inputs: [
            {
              id: "ema_short",
              name: "当前短周期(自动)",
              type: "integer",
              defval: 0,
              min: 0,
              max: 2000,
              group: "当前周期",
            },
            {
              id: "ema_long",
              name: "当前长周期(自动)",
              type: "integer",
              defval: 0,
              min: 0,
              max: 3000,
              group: "当前周期",
            },
            {
              id: "short_min",
              name: "短均线范围-最小",
              type: "integer",
              defval: 20,
              min: 2,
              max: 200,
              group: "短均线搜索范围",
            },
            {
              id: "short_max",
              name: "短均线范围-最大",
              type: "integer",
              defval: 50,
              min: 2,
              max: 200,
              group: "短均线搜索范围",
            },
            {
              id: "long_min",
              name: "长均线范围-最小",
              type: "integer",
              defval: 50,
              min: 2,
              max: 500,
              group: "长均线搜索范围",
            },
            {
              id: "long_max",
              name: "长均线范围-最大",
              type: "integer",
              defval: 200,
              min: 2,
              max: 500,
              group: "长均线搜索范围",
            },
            {
              id: "min_ratio",
              name: "长短最小倍数",
              type: "float",
              defval: 2.0,
              min: 1.0,
              max: 10.0,
              step: 0.1,
              group: "约束",
            },
            {
              id: "show_cross_region",
              name: "显示压力/支撑区域",
              type: "bool",
              defval: false,
              group: "压力/支撑区域",
            },
          ],
          format: {},
        },
        constructor: function () {
          // 重置指标状态：新增指标、切换标的/周期或从头重算时使用
          const resetState = (instance) => {
            instance._previous = null;
            instance._pending = emptyPending();
            instance._activeRegion = null;
            instance._lastBarState = null;
          };

          resetState(this);
          this.init = function () {
            resetState(this);
          };

          this._updateCrossRegion = function (previous, current) {
            CROSS_PAIRS.forEach((pair) => {
              const previousDiff = previous[pair.a] - previous[pair.b];
              const currentDiff = current[pair.a] - current[pair.b];
              let type = null;

              // 差值由非负转为负视为下穿（压力），由非正转为正视为上穿（支撑）
              if (previousDiff >= 0 && currentDiff < 0) {
                type = "resistance";
              } else if (previousDiff <= 0 && currentDiff > 0) {
                type = "support";
              }
              if (!type) return;

              // 出现反向交叉时丢弃未凑齐的反向区域，防止上下穿点混用
              const opposite = type === "resistance" ? "support" : "resistance";
              this._pending[opposite] = {};

              // 按两根 K 线之间的线性插值计算均线交叉瞬间的价格
              const ratio = previousDiff / (previousDiff - currentDiff);
              this._pending[type][pair.id] =
                previous[pair.a] +
                ratio * (current[pair.a] - previous[pair.a]);

              const prices = Object.values(this._pending[type]);
              if (prices.length !== 3) return;

              // 三组均线完成同向交叉后，三个交叉点中的最高/最低价即区域上下沿
              this._activeRegion = {
                type: type,
                high: Math.max(...prices),
                low: Math.min(...prices),
              };
              this._pending = emptyPending();
            });
          };

          this.main = function (context, inputCallback) {
            this._context = context;
            this._input = inputCallback;

            // 平台会把自适应 EMA 参数接口返回的参数写入该全局对象，
            // key 为 “标的ticker_周期”，例如 a:SH.000001_1D
            const ticker = PineJS.Std.ticker(context) || "";
            const period = context.symbol.period;
            const dataKey = ticker + "_" + period;
            const globalParams =
              (window.chanlun_adaptive_ema_params || {})[dataKey] || {};

            // 平台会把接口返回的周期回显到前两个输入；输入为 0 时使用全局参数兜底
            const shortPeriod =
              this._input(0) > 0 ? this._input(0) : globalParams.short || 30;
            const longPeriod =
              this._input(1) > 0 ? this._input(1) : globalParams.long || 100;
            const showCrossRegion = !!this._input(7);
            const time = PineJS.Std.time(context);

            const midPeriod = Math.round((shortPeriod + longPeriod) / 2);
            const c = context.new_var(PineJS.Std.close(context));
            const shortValue = PineJS.Std.ema(c, shortPeriod, context);
            const longValue = PineJS.Std.ema(c, longPeriod, context);
            const midValue = PineJS.Std.ema(c, midPeriod, context);
            const current = {
              time: time / 1000,
              short: shortValue,
              mid: midValue,
              long: longValue,
            };

            // 最新 K 线会随行情反复计算：先恢复到该 K 线上一次计算前的状态，
            // 再基于最新收盘价重新判断，避免同一个交叉被重复累计。
            if (
              this._previous &&
              current.time === this._previous.time &&
              this._lastBarState
            ) {
              this._previous = this._lastBarState.previous;
              this._pending = copyPending(this._lastBarState.pending);
              this._activeRegion = copyRegion(this._lastBarState.activeRegion);
            } else {
              // 时间倒退说明图表正在从头重算（或切换了周期/参数），清空旧状态
              if (this._previous && current.time < this._previous.time) {
                resetState(this);
              }
              this._lastBarState = {
                previous: this._previous,
                pending: copyPending(this._pending),
                activeRegion: copyRegion(this._activeRegion),
              };
            }

            if (
              this._previous &&
              [this._previous, current].every((values) =>
                [values.short, values.mid, values.long, values.time].every(
                  Number.isFinite
                )
              )
            ) {
              this._updateCrossRegion(this._previous, current);
            }

            this._previous = current;

            // 三个交叉点全部出现后才能确认区域。为避免未来函数，水平线从确认
            // K 线开始向前延伸；区域上下沿仍取三个交叉点中的最高/最低价。
            const region = showCrossRegion ? this._activeRegion : null;
            const regionType = region ? region.type : null;
            return [
              shortValue,
              longValue,
              midValue,
              regionType === "resistance" ? region.high : NaN,
              regionType === "resistance" ? region.low : NaN,
              regionType === "support" ? region.high : NaN,
              regionType === "support" ? region.low : NaN,
            ];
          };
        },
      };
    },
  };
})();
