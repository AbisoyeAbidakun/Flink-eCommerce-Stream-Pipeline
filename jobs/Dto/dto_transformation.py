from dataclasses import dataclass
from datetime import datetime, date

@dataclass
class Transaction:
    transactionId: str
    productId: str
    productName: str
    productCategory: str
    productPrice: float
    productQuantity: int
    productBrand: str
    totalAmount: float
    currency: str
    customerId: str
    transactionDate: datetime
    paymentMethod: str

@dataclass
class SalesPerMonth:
    year: int
    month: int
    totalSales: float

@dataclass
class SalesPerDay:
    transactionDate: date
    totalSales: float

@dataclass
class SalesPerCategory:
    transactionDate: date
    category: str
    totalSales: float
