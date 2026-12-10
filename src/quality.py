import math


def build_report(source, valid, rejected, duplicates, threshold):
    if not math.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError('MAX_REJECTION_RATE must be between 0 and 1')
    if min(source, valid, rejected, duplicates) < 0:
        raise ValueError('Counts cannot be negative')
    reconciled = source == valid + rejected + duplicates
    rate = rejected / source if source else 0.0
    return {'source_rows': source, 'valid_rows': valid, 'rejected_rows': rejected,
            'duplicate_rows': duplicates, 'reconciled': reconciled,
            'rejection_rate': rate, 'max_rejection_rate': threshold,
            'passed': source > 0 and valid > 0 and reconciled and rate <= threshold}
