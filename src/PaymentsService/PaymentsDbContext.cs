using Microsoft.EntityFrameworkCore;

namespace PaymentsService;

public sealed class PaymentsDbContext(DbContextOptions<PaymentsDbContext> options) : DbContext(options)
{
    public DbSet<Account> Accounts => Set<Account>();
    public DbSet<Payment> Payments => Set<Payment>();
    public DbSet<InboxMessage> Inbox => Set<InboxMessage>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Account>(entity =>
        {
            entity.ToTable("accounts");
            entity.HasKey(account => account.UserId);
            entity.Property(account => account.UserId).HasColumnName("user_id");
            entity.Property(account => account.Balance).HasColumnName("balance").HasPrecision(18, 2);
        });

        modelBuilder.Entity<Payment>(entity =>
        {
            entity.ToTable("payments");
            entity.HasKey(payment => payment.Id);
            entity.HasIndex(payment => payment.OrderId).IsUnique();
            entity.Property(payment => payment.Amount).HasPrecision(18, 2);
        });

        modelBuilder.Entity<InboxMessage>(entity =>
        {
            entity.ToTable("payment_inbox");
            entity.HasKey(message => message.MessageId);
        });

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("payment_outbox");
            entity.HasKey(message => message.MessageId);
            entity.HasIndex(message => new { message.PublishedAt, message.CreatedAt });
            entity.Property(message => message.Payload).IsRequired();
        });
    }
}
