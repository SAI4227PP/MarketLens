#include <cmath>
#include <cstddef>
#include <deque>
#include <optional>

namespace marketlens {

struct OrderFlowSignal {
    double vpin;
    double signed_volume_ratio;
    std::size_t sample_size;
};

class OrderFlowEngine {
public:
    explicit OrderFlowEngine(std::size_t window) : window_(window) {}

    std::optional<OrderFlowSignal> update(double buy_volume, double sell_volume) {
        if (buy_volume < 0.0 || sell_volume < 0.0) {
            return std::nullopt;
        }

        const double total = buy_volume + sell_volume;
        if (total <= 0.0) {
            return std::nullopt;
        }

        const double imbalance = std::abs(buy_volume - sell_volume);
        imbalances_.push_back(imbalance);
        totals_.push_back(total);

        if (imbalances_.size() > window_) {
            imbalances_.pop_front();
            totals_.pop_front();
        }

        if (imbalances_.size() < 3) {
            return std::nullopt;
        }

        double sum_imbalance = 0.0;
        double sum_total = 0.0;
        for (std::size_t i = 0; i < imbalances_.size(); ++i) {
            sum_imbalance += imbalances_[i];
            sum_total += totals_[i];
        }

        if (sum_total <= 0.0) {
            return std::nullopt;
        }

        return OrderFlowSignal{
            .vpin = sum_imbalance / sum_total,
            .signed_volume_ratio = (buy_volume - sell_volume) / total,
            .sample_size = imbalances_.size(),
        };
    }

private:
    std::size_t window_;
    std::deque<double> imbalances_;
    std::deque<double> totals_;
};

} // namespace marketlens
