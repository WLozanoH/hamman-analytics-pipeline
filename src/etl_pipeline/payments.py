"""Normalización y clasificación de métodos de pago."""


def clean_payment_method(df):
    """Normaliza métodos de pago."""

    df["metodo_de_pago"] = (
        df["metodo_de_pago"]
        .astype("string")
        .str.upper()
        .str.strip())

    pagos = {
        "TC": "TARJETA",
        "YAPE": "YAPE",
        "EFECTIVO": "EFECTIVO",
        "-": "OTRO",
        "TARJETA": "TARJETA",
        "T": "TARJETA",
        "E": "EFECTIVO",
        "QR": "QR",
        "TCÇ": "TARJETA",
        "EFECTIVO 100 Y VUELTO POR YAPE 40": "EFECTIVO",
        "YA": "YAPE",
        "NAN": "OTRO",
        "<NA>": "OTRO"
    }

    df["metodo_de_pago"] = df["metodo_de_pago"].replace(pagos)
    df["metodo_de_pago"] = df["metodo_de_pago"].fillna("OTRO")

    return df


def classify_giftcard_membership(df):
    """
    Clasifica pagos como membresía cuando el total
    es igual a cero y método de pago es 'OTRO'.
    """
    mask = (df["total"] == 0) & (df["metodo_de_pago"] == "OTRO")
    df.loc[mask, "metodo_de_pago"] = "MEMBRESIA / GIFT CARD"

    return df
