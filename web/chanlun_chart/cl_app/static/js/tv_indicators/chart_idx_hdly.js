var TvIdxHDLY = (function () {
  return {
    idx: function (PineJS) {
      return {
        name: "海底捞月/射日",
        metainfo: {
          _metainfoVersion: 53,
          id: "CustomIndicatorsHDLY@tv-basicstudies-1",
          description: "东@海底捞月/射日",
          shortDescription: "海底捞月/射日",
          is_price_study: false,
          isCustomIndicator: true,
          plots: [
            {
              id: "plot_down_green",
              type: "line",
            },
            {
              id: "plot_down_red",
              type: "line",
            },
            {
              id: "plot_up_red",
              type: "line",
            },
            {
              id: "plot_up_green",
              type: "line",
            },
          ],
          defaults: {
            palettes: {},
            styles: {
              plot_down_green: {
                linestyle: 0,
                linewidth: 1,
                plottype: 5,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#089981",
              },
              plot_down_red: {
                linestyle: 0,
                linewidth: 1,
                plottype: 5,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#f23645",
              },
              plot_up_red: {
                linestyle: 0,
                linewidth: 1,
                plottype: 5,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#f23645",
              },
              plot_up_green: {
                linestyle: 0,
                linewidth: 1,
                plottype: 5,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#089981",
              },
            },
            inputs: {
              lookback_period: 30,
            },
          },
          palettes: {},
          styles: {
            plot_down_green: {
              title: "海底捞月绿色线",
              histogramBase: 0,
            },
            plot_down_red: {
              title: "海底捞月红色线",
              histogramBase: 0,
            },
            plot_up_red: {
              title: "射日红色线",
              histogramBase: 0,
            },
            plot_up_green: {
              title: "射日绿色线",
              histogramBase: 0,
            },
          },
          inputs: [
            {
              id: "lookback_period",
              name: "新高新低周期",
              type: "integer",
              defval: 30,
              min: 1,
              max: 1000,
            },
          ],
          format: {},
        },
        constructor: function () {
          this.init = function (context, inputCallback) {
            this.prev_big_money = NaN;
            this.prev_shooting_sun = NaN;
          };
          this.main = function (context, inputCallback) {
            this._context = context;
            this._input = inputCallback;
            const lookbackPeriod = this._input(0);
            const l = this._context.new_var(PineJS.Std.low(this._context));
            const h = this._context.new_var(PineJS.Std.high(this._context));

            // VARB:REF(LOW,1),NODRAW;
            const varb = this._context.new_var(l.get(1));
            // VARC:SMA(ABS(LOW-VARB),3,1)/SMA(MAX(LOW-VARB,0),3,1)*100,NODRAW;
            const abs_low_varb = this._context.new_var(
              PineJS.Std.abs(l.get(0) - varb.get(0))
            );
            const max_low_varb = this._context.new_var(
              PineJS.Std.max(l.get(0) - varb.get(0), 0)
            );

            // 实现SMA(X,N,M)函数，等同于EMA中的权重M/N
            const sma_abs = this._context.new_var(
              PineJS.Std.ema(abs_low_varb, 5, this._context)
            );
            const sma_max = this._context.new_var(
              PineJS.Std.ema(max_low_varb, 5, this._context)
            );
            const varc = this._context.new_var(
              (sma_abs.get(0) / sma_max.get(0)) * 100
            );
            // VARD:EMA(IF(CLOSE*1.35,VARC*10,VARC/10),3),NODRAW;
            const if_value = this._context.new_var(varc.get(0) * 10);

            const vard = this._context.new_var(
              PineJS.Std.ema(if_value, 3, this._context)
            );

            // VARE:LLV(LOW,N),NODRAW;
            const vare = this._context.new_var(
              PineJS.Std.lowest(l, lookbackPeriod, this._context)
            );
            // VARF:HHV(VARD,N),NODRAW;
            const varf = this._context.new_var(
              PineJS.Std.highest(vard, lookbackPeriod, this._context)
            );
            // BIG_MONEY: EMA(IF(LOW<=VARE,(VARD+VARF*2)/2,0),3)/618,NODRAW;
            const if_money = this._context.new_var(
              l.get(0) <= vare.get(0) ? (vard.get(0) + varf.get(0) * 2) / 2 : 0
            );
            const big_money = this._context.new_var(
              PineJS.Std.ema(if_money, 3, this._context) / 618
            );

            const high_varb = this._context.new_var(h.get(1));
            const abs_high_varb = this._context.new_var(
              PineJS.Std.abs(h.get(0) - high_varb.get(0))
            );
            const max_high_varb = this._context.new_var(
              PineJS.Std.max(high_varb.get(0) - h.get(0), 0)
            );
            const sma_high_abs = this._context.new_var(
              PineJS.Std.ema(abs_high_varb, 5, this._context)
            );
            const sma_high_max = this._context.new_var(
              PineJS.Std.ema(max_high_varb, 5, this._context)
            );
            const high_varc = this._context.new_var(
              (sma_high_abs.get(0) / sma_high_max.get(0)) * 100
            );
            const high_if_value = this._context.new_var(high_varc.get(0) * 10);
            const high_vard = this._context.new_var(
              PineJS.Std.ema(high_if_value, 3, this._context)
            );
            const high_vare = this._context.new_var(
              PineJS.Std.highest(h, lookbackPeriod, this._context)
            );
            const high_varf = this._context.new_var(
              PineJS.Std.highest(high_vard, lookbackPeriod, this._context)
            );
            const if_shooting_sun = this._context.new_var(
              h.get(0) >= high_vare.get(0)
                ? (high_vard.get(0) + high_varf.get(0) * 2) / 2
                : 0
            );
            const shooting_sun = this._context.new_var(
              PineJS.Std.ema(if_shooting_sun, 3, this._context) / 618
            );

            let down_green_value = NaN;
            let down_red_value = NaN;
            let up_red_value = NaN;
            let up_green_value = NaN;

            if (big_money.get(0) > -150) {
              try {
                const current_big_money = big_money.get(0);
                if (isNaN(current_big_money)) {
                  return [NaN, NaN, NaN, NaN];
                }
              } catch (error) {
                return [NaN, NaN, NaN, NaN];
              }

              if (big_money.get(0) > this.prev_big_money) {
                down_green_value = big_money.get(0) * -2;
              } else if (big_money.get(0) < this.prev_big_money) {
                down_red_value = big_money.get(0) * -2;
              }
            }

            if (shooting_sun.get(0) > -150) {
              try {
                const current_shooting_sun = shooting_sun.get(0);
                if (isNaN(current_shooting_sun)) {
                  return [down_green_value, down_red_value, NaN, NaN];
                }
              } catch (error) {
                return [down_green_value, down_red_value, NaN, NaN];
              }

              if (shooting_sun.get(0) > this.prev_shooting_sun) {
                up_red_value = shooting_sun.get(0) * 2;
              } else if (shooting_sun.get(0) < this.prev_shooting_sun) {
                up_green_value = shooting_sun.get(0) * 2;
              }
            }

            // 更新前一个周期的指标值
            this.prev_big_money = big_money.get(0);
            this.prev_shooting_sun = shooting_sun.get(0);
            return [down_green_value, down_red_value, up_red_value, up_green_value];
          };
        },
      };
    },
  };
})();
