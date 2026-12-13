var TvIdxChanlunAdaptiveEMA = (function () {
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
            },
            inputs: {
              ema_short: 0,
              ema_long: 0,
              short_min: 15,
              short_max: 40,
              long_min: 30,
              long_max: 200,
              min_ratio: 1.5,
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
              defval: 15,
              min: 2,
              max: 200,
              group: "短均线搜索范围",
            },
            {
              id: "short_max",
              name: "短均线范围-最大",
              type: "integer",
              defval: 40,
              min: 2,
              max: 200,
              group: "短均线搜索范围",
            },
            {
              id: "long_min",
              name: "长均线范围-最小",
              type: "integer",
              defval: 30,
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
              defval: 1.5,
              min: 1.0,
              max: 10.0,
              step: 0.1,
              group: "约束",
            },
          ],
          format: {},
        },
        constructor: function () {
          this.main = function (context, inputCallback) {
            this._context = context;
            this._input = inputCallback;

            // 平台会把 /tv/adaptive_ema_params 返回的参数写入该全局对象，
            // key 为 “标的ticker_周期”，例如 a:SH.000001_1D
            const ticker = PineJS.Std.ticker(context) || "";
            const period = context.symbol.period;
            const globalParams =
              (window.chanlun_adaptive_ema_params || {})[
                ticker + "_" + period
              ] || {};

            // 平台会把接口返回的周期回显到前两个输入；输入为 0 时使用全局参数兜底
            const shortPeriod =
              this._input(0) > 0 ? this._input(0) : globalParams.short || 30;
            const longPeriod =
              this._input(1) > 0 ? this._input(1) : globalParams.long || 100;

            const c = context.new_var(PineJS.Std.close(context));
            return [
              PineJS.Std.ema(c, shortPeriod, context),
              PineJS.Std.ema(c, longPeriod, context),
            ];
          };
        },
      };
    },
  };
})();
