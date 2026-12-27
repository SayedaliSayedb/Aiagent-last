namespace Aiagent.Services.Adaptive;

public sealed class RlsEstimator
{
    private readonly object _gate = new();
    private readonly int _dimensions;
    private readonly double _forgettingFactor;
    private readonly double _initialCovariance;
    private readonly double[,] _covariance;
    private readonly double[] _theta;
    private long _updateCount;
    private double _residualEwma;
    private double _residualVarianceEwma;
    private bool _hasResidual;
    private bool _hasResidualVariance;
    private int _minConcurrency = int.MaxValue;
    private int _maxConcurrency = int.MinValue;

    private double _sumAbsoluteError;
    private double _sumSquaredError;
    private long _errorCount;

    public RlsEstimator(int dimensions, double forgettingFactor, double initialCovariance)
    {
        if (dimensions < 1) throw new ArgumentOutOfRangeException(nameof(dimensions));
        if (forgettingFactor <= 0 || forgettingFactor > 1)
            throw new ArgumentOutOfRangeException(nameof(forgettingFactor));
        if (initialCovariance <= 0) throw new ArgumentOutOfRangeException(nameof(initialCovariance));

        _dimensions = dimensions;
        _forgettingFactor = forgettingFactor;
        _initialCovariance = initialCovariance;
        _theta = new double[dimensions];
        _covariance = new double[dimensions, dimensions];
        for (var i = 0; i < dimensions; i++)
            _covariance[i, i] = initialCovariance;
    }

    /// <summary>Reset the estimator before replaying raw observations against newly derived local SLO targets.</summary>
    public void Reset()
    {
        lock (_gate)
        {
            Array.Clear(_theta, 0, _theta.Length);
            for (var i = 0; i < _dimensions; i++)
            {
                for (var j = 0; j < _dimensions; j++)
                    _covariance[i, j] = i == j ? _initialCovariance : 0.0;
            }
            _updateCount = 0;
            _residualEwma = 0;
            _residualVarianceEwma = 0;
            _hasResidual = false;
            _hasResidualVariance = false;
            _minConcurrency = int.MaxValue;
            _maxConcurrency = int.MinValue;
            _sumAbsoluteError = 0;
            _sumSquaredError = 0;
            _errorCount = 0;
        }
    }

    public long UpdateCount { get { lock (_gate) return _updateCount; } }
    public double ResidualEwma { get { lock (_gate) return _hasResidual ? _residualEwma : 0; } }
    public double MeanAbsoluteError { get { lock (_gate) return _errorCount > 0 ? _sumAbsoluteError / _errorCount : 0; } }
    public double RootMeanSquaredError { get { lock (_gate) return _errorCount > 0 ? Math.Sqrt(_sumSquaredError / _errorCount) : 0; } }
    public int MinObservedConcurrency { get { lock (_gate) return _minConcurrency == int.MaxValue ? 0 : _minConcurrency; } }
    public int MaxObservedConcurrency { get { lock (_gate) return _maxConcurrency == int.MinValue ? 0 : _maxConcurrency; } }

    public bool Update(double[] features, double observation, int observedConcurrency)
    {
        if (features is null || features.Length != _dimensions || !double.IsFinite(observation)) return false;
        if (features.Any(v => !double.IsFinite(v))) return false;

        lock (_gate)
        {
            var predicted = Dot(_theta, features);
            var residual = observation - predicted;
            if (!double.IsFinite(predicted) || !double.IsFinite(residual)) return false;
            var px = new double[_dimensions];
            for (var i = 0; i < _dimensions; i++)
                for (var j = 0; j < _dimensions; j++)
                    px[i] += _covariance[i, j] * features[j];

            var denominator = _forgettingFactor;
            for (var i = 0; i < _dimensions; i++)
                denominator += features[i] * px[i];

            if (!double.IsFinite(denominator) || denominator <= 1e-12)
                return false;

            var gain = new double[_dimensions];
            for (var i = 0; i < _dimensions; i++)
                gain[i] = px[i] / denominator;

            for (var i = 0; i < _dimensions; i++)
                _theta[i] += gain[i] * residual;

            var xTP = new double[_dimensions];
            for (var j = 0; j < _dimensions; j++)
                for (var i = 0; i < _dimensions; i++)
                    xTP[j] += features[i] * _covariance[i, j];

            for (var i = 0; i < _dimensions; i++)
                for (var j = 0; j < _dimensions; j++)
                    _covariance[i, j] = (_covariance[i, j] - gain[i] * xTP[j]) / _forgettingFactor;

            for (var i = 0; i < _dimensions; i++)
            {
                for (var j = i + 1; j < _dimensions; j++)
                {
                    var symmetric = (_covariance[i, j] + _covariance[j, i]) / 2.0;
                    _covariance[i, j] = symmetric;
                    _covariance[j, i] = symmetric;
                }
                if (!double.IsFinite(_theta[i])) _theta[i] = 0;
                if (!double.IsFinite(_covariance[i, i]) || _covariance[i, i] < 1e-9)
                    _covariance[i, i] = 1e-9;
            }

            _residualEwma = _hasResidual ? 0.9 * _residualEwma + 0.1 * Math.Abs(residual) : Math.Abs(residual);
            if (_updateCount >= 2)
            {
                _residualVarianceEwma = _hasResidualVariance
                    ? 0.9 * _residualVarianceEwma + 0.1 * residual * residual
                    : residual * residual;
                _hasResidualVariance = true;
            }
            _hasResidual = true;
            _updateCount++;
            _minConcurrency = Math.Min(_minConcurrency, observedConcurrency);
            _maxConcurrency = Math.Max(_maxConcurrency, observedConcurrency);

            _sumAbsoluteError += Math.Abs(residual);
            _sumSquaredError += residual * residual;
            _errorCount++;

            return true;
        }
    }

    public bool TryPredict(double[] features, out double prediction, bool allowNegative = false)
    {
        prediction = 0;
        if (features is null || features.Length != _dimensions || features.Any(v => !double.IsFinite(v)))
            return false;
        lock (_gate)
        {
            if (_updateCount < 2) return false;
            prediction = Dot(_theta, features);
            return double.IsFinite(prediction) && (allowNegative || prediction >= 0);
        }
    }

    public bool TryPredictWithUncertainty(
        double[] features,
        out double prediction,
        out double standardDeviation,
        bool allowNegative = false)
    {
        prediction = 0;
        standardDeviation = double.PositiveInfinity;
        if (features is null || features.Length != _dimensions || features.Any(v => !double.IsFinite(v)))
            return false;

        lock (_gate)
        {
            if (_updateCount < 3 || !_hasResidualVariance) return false;

            prediction = Dot(_theta, features);
            if (!double.IsFinite(prediction) || (!allowNegative && prediction < 0))
                return false;

            var leverage = 0.0;
            for (var i = 0; i < _dimensions; i++)
                for (var j = 0; j < _dimensions; j++)
                    leverage += features[i] * _covariance[i, j] * features[j];

            if (!double.IsFinite(leverage)) return false;

            // Approximate predictive spread: residual variance times (1 + parameter leverage).
            // This is a conservative engineering estimate, not a calibrated statistical confidence interval.
            var predictiveVariance = _residualVarianceEwma * (1.0 + Math.Max(0.0, leverage));
            standardDeviation = Math.Sqrt(Math.Max(0.0, predictiveVariance));
            return double.IsFinite(standardDeviation);
        }
    }

    private static double Dot(double[] left, double[] right)
    {
        var sum = 0.0;
        for (var i = 0; i < left.Length; i++) sum += left[i] * right[i];
        return sum;
    }
}