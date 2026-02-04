import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { HttpClient } from '@angular/common/http';

@Component({
  selector: 'app-transactions',
  standalone: true,
  imports: [CommonModule, FormsModule],
  template: `
    <div class="container">
      <div class="card">
        <h2>Initiate Transaction</h2>

        <div class="field">
          <label>Payer</label>
          <input [(ngModel)]="payer" />
        </div>

        <div class="field">
          <label>Payee</label>
          <input [(ngModel)]="payee" />
        </div>

        <div class="field">
          <label>Amount</label>
          <input type="number" [(ngModel)]="amount" />
        </div>

        <button (click)="submit()">Submit</button>

        <div class="result" *ngIf="txnId">
          <p><b>Transaction ID:</b> {{ txnId }}</p>
          <p><b>Status:</b> {{ status }}</p>
        </div>
      </div>
    </div>
  `
})
export class TransactionsComponent {

  payer = '';
  payee = '';
  amount: any = 0;

  txnId = '';
  status = '';

  constructor(private http: HttpClient) {}

  submit() {
    this.http.post<any>('http://localhost:3000/api/tx/initiate', {
      payerId: this.payer,
      payeeId: this.payee,
      amount: Number(this.amount)
    }).subscribe(res => {
      this.txnId = res.txnId;
      this.status = res.status;
    });
  }
}
